//go:build measure240

package query_test

// The facet scan measurement harness (#240): a search with the four
// built-in facets next to the same search alone, through the real
// Executor, on an open segment of random 2KB events (#217's data), on
// the same rows sealed, and on a sealed hour of 1KB random-word events
// whose host is unique on every row. It is behind the measure240 build
// tag, so `go test ./...` and CI skip it; check it compiles with
// `go vet -tags measure240 ./internal/query`. It uses only exported
// API, so the same file measures main for the before numbers. Run by
// hand with:
//
//	LP240_DIR=<dir> go test -tags measure240 ./internal/query -run '^TestMeasure240$' -v -timeout 90m
//
// LP240_PARTS picks the fixtures (default "open,sealed2kb,sealed1kb").
// LP240_N is the open segment's events (default 600,000). Fixtures are
// kept in LP240_DIR between runs. LP240_OUT, when set, is a folder that
// gets each case's facets as JSON, to compare before and after.
// LP240_PROTO=1 also times hand-written one-statement forms of the four
// facets on the same data.
//
// Each line it logs starts with M240.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

var m240Now = time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)

const m240Cols = `CAST("timestamp" AS TIMESTAMPTZ) AS "timestamp", service, level, message, host, source, CAST(attributes AS JSON) AS attributes, raw`

func m240Manager(t *testing.T, dir string, cat *catalog.Catalog) *segments.Manager {
	t.Helper()
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return m240Now },
		EventSize: 2048, MaxThreads: 16, RowGroupSize: limits.RowGroupRows(2048),
	})
	if err != nil {
		t.Fatal(err)
	}
	return mgr
}

func m240Exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func TestMeasure240(t *testing.T) {
	root := os.Getenv("LP240_DIR")
	if root == "" {
		t.Skip("set LP240_DIR")
	}
	parts := os.Getenv("LP240_PARTS")
	if parts == "" {
		parts = "open,sealed2kb,sealed1kb"
	}
	n := 600_000
	if v := os.Getenv("LP240_N"); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &n); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range strings.Split(parts, ",") {
		switch p {
		case "open":
			m240Open(t, filepath.Join(root, fmt.Sprintf("open-%d", n)), n)
		case "calib":
			m240Calib(t, filepath.Join(root, fmt.Sprintf("open-%d", n)), n)
		case "sealed2kb":
			m240Sealed(t, filepath.Join(root, fmt.Sprintf("sealed2kb-%d", n)), "sealed2kb", 2048, func(path string) {
				m240SealOpen(t, filepath.Join(root, fmt.Sprintf("open-%d", n)), n, path)
			})
		case "sealed1kb":
			m240Sealed(t, filepath.Join(root, fmt.Sprintf("sealed1kb-%d", n)), "sealed1kb", 1024, func(path string) {
				m240Words(t, path, n)
			})
		default:
			t.Fatalf("unknown part %q", p)
		}
	}
}

// m240Fixture writes n random 2KB events into dir's open segment,
// largeTerm in 1% of them.
func m240Fixture(t *testing.T, dir string, n int) {
	if m240Exists(filepath.Join(dir, "done")) {
		return
	}
	_ = os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	mgr := m240Manager(t, dir, cat)
	start := time.Now()
	r := rand.New(rand.NewSource(1))
	for b := 0; b < n; b += 500 {
		evs := pagingEvents(b, 500, "")
		for i := range evs {
			msg := randomText(r, 1900)
			if (b+i)%100 == 0 {
				msg = msg[:900] + " " + largeTerm + " " + msg[911:]
			}
			evs[i].Message = msg
			evs[i].Rest = randomText(r, 2100)
		}
		if err := mgr.Flush(ctx, evs); err != nil {
			t.Fatal(err)
		}
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("M240 fixture open events=%d written in %s", n, time.Since(start).Round(time.Second))
	if err := os.WriteFile(filepath.Join(dir, "done"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func m240Requests() map[string]query.Request {
	base := query.Request{
		From: time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 13, 0, 0, 0, 0, time.UTC),
		MaxTimeRange: 48 * time.Hour, Limit: 50, FacetSampleSize: 24,
	}
	term := base
	term.Search = largeTerm
	return map[string]query.Request{"term": term, "all": base}
}

var m240Facets = []query.FacetSpec{
	{Name: "service", Field: "service", CardinalityCap: 100},
	{Name: "level", Field: "level", CardinalityCap: 10},
	{Name: "host", Field: "host", CardinalityCap: 50},
	{Name: "source", Field: "source", CardinalityCap: 50},
}

// m240Cases times the search alone and with the four facets, best of
// three after a warm-up, and logs each facet statement's time.
func m240Cases(t *testing.T, part string, exec *query.Executor) {
	ctx := context.Background()
	reqs := m240Requests()
	var mu sync.Mutex
	type mark struct {
		form string
		at   time.Time
	}
	var marks []mark
	defer query.SetFacetStmtHookForTest(func(_, form string) error {
		mu.Lock()
		marks = append(marks, mark{form, time.Now()})
		mu.Unlock()
		return nil
	})()
	for _, name := range []string{"term", "all"} {
		alone := reqs[name]
		with := alone
		with.Facets = m240Facets
		for _, r := range []query.Request{alone, with} {
			if _, err := exec.Run(ctx, r); err != nil {
				t.Fatalf("%s %s warm-up: %v", part, name, err)
			}
		}
		best := func(r query.Request) (time.Duration, query.Response, string) {
			b := time.Hour
			var resp query.Response
			var stmts string
			for i := 0; i < 3; i++ {
				mu.Lock()
				marks = nil
				mu.Unlock()
				st := time.Now()
				got, err := exec.Run(ctx, r)
				el := time.Since(st)
				end := time.Now()
				if err != nil {
					t.Fatalf("%s %s: %v", part, name, err)
				}
				if el < b {
					b, resp = el, got
					mu.Lock()
					var parts []string
					for k, m := range marks {
						next := end
						if k+1 < len(marks) {
							next = marks[k+1].at
						}
						parts = append(parts, fmt.Sprintf("%s=%.0fms", m.form, float64(next.Sub(m.at).Microseconds())/1000))
					}
					stmts = strings.Join(parts, ",")
					mu.Unlock()
				}
			}
			return b, resp, stmts
		}
		da, ra, _ := best(alone)
		dw, rw, stmts := best(with)
		t.Logf("M240 part=%s case=%s search_ms=%.0f with_facets_ms=%.0f facet_ms=%d ratio=%.2f events=%d/%d toolarge=%d/%d stmts=[%s]",
			part, name, ms(da), ms(dw), rw.Stats.FacetDurationMs, ms(dw)/ms(da), len(ra.Events), len(rw.Events), len(ra.TooLarge), len(rw.TooLarge), stmts)
		var vals []string
		for _, f := range m240Facets {
			fr := rw.Facets[f.Name]
			var vs []string
			for _, v := range fr.Values {
				vs = append(vs, fmt.Sprintf("%s:%d", v.Value, v.Count))
			}
			vals = append(vals, fmt.Sprintf("%s{approx=%v est=%d hit=%d unavail=%q %s}", f.Name, fr.Approximate, fr.DistinctEstimate, fr.SampleSegments, fr.Unavailable, m240Head(vs, 6)))
		}
		t.Logf("M240 part=%s case=%s facets %s", part, name, strings.Join(vals, " "))
		if out := os.Getenv("LP240_OUT"); out != "" {
			b, err := json.MarshalIndent(rw.Facets, "", " ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(out, part+"-"+name+".json"), b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func m240Head(vs []string, n int) string {
	if len(vs) > n {
		return strings.Join(vs[:n], ",") + fmt.Sprintf(",...(%d)", len(vs))
	}
	return strings.Join(vs, ",")
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func m240Open(t *testing.T, dir string, n int) {
	m240Fixture(t, dir, n)
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	opened := time.Now()
	mgr := m240Manager(t, dir, cat)
	defer mgr.Close()
	if _, err := mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	id := mgr.CurrentSegmentID()
	var threads, limit string
	rows, _, err := mgr.QueryActive(ctx, id, `SELECT current_setting('threads')::VARCHAR, current_setting('memory_limit')`)
	if err != nil {
		t.Fatal(err)
	}
	if rows.Next() {
		_ = rows.Scan(&threads, &limit)
	}
	rows.Close()
	t.Logf("M240 part=open events=%d threads=%s memory_limit=%s reopen=%s", n, threads, limit, time.Since(opened).Round(time.Millisecond))
	exec := query.NewExecutor(cat, mgr, slog.New(slog.NewTextHandler(io.Discard, nil)))
	m240Cases(t, "open", exec)
	if os.Getenv("LP240_PROTO") == "1" {
		run := func(q string, args ...any) (int, error) {
			rows, _, err := mgr.QueryActive(ctx, id, q, args...)
			if err != nil {
				return 0, err
			}
			defer rows.Close()
			k := 0
			for rows.Next() {
				k++
			}
			return k, rows.Err()
		}
		m240Proto(t, "open", "events", func(string) []m240Variant { return []m240Variant{{label: "open", run: run}} })
	}
}

// m240SealOpen copies the open fixture's rows into one parquet file at
// path, in row groups the way the seal writes them.
func m240SealOpen(t *testing.T, openDir string, n int, path string) {
	m240Fixture(t, openDir, n)
	ctx := context.Background()
	files, err := filepath.Glob(filepath.Join(openDir, "segments", "active", "*.duckdb"))
	if err != nil || len(files) != 1 {
		t.Fatalf("open segment files %v: %v", files, err)
	}
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "1GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	for _, q := range []string{
		"SET threads=1", "SET preserve_insertion_order=false",
		"ATTACH '" + files[0] + "' AS a (READ_ONLY)", "ATTACH '" + files[0] + ".b' AS b (READ_ONLY)",
		fmt.Sprintf(`COPY (SELECT %s FROM (SELECT * FROM a.main.events UNION ALL SELECT * FROM b.main.events)) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '%s')`,
			m240Cols, path, duckdb.SealRowGroupBytes),
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// m240Words writes n 1KB events of random words into path: a unique
// host, the term in 1%.
func m240Words(t *testing.T, path string, n int) {
	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "4GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	exec := func(q string, args ...any) {
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("SET threads=1")
	exec("SET preserve_insertion_order=false")
	exec("CREATE TABLE words (id INTEGER, w VARCHAR)")
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 2000; i++ {
		b := make([]byte, 2+r.Intn(9))
		for j := range b {
			b[j] = byte('a' + r.Intn(26))
		}
		exec("INSERT INTO words VALUES (?, ?)", i, string(b))
	}
	from := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	step := int64(time.Hour/time.Microsecond) / int64(n)
	sel := fmt.Sprintf(`WITH wl AS (SELECT list(w ORDER BY id) AS l FROM words),
		b AS (SELECT i, 'req ' || i || CASE WHEN i %% 100 = 0 THEN ' %s ' ELSE ' ' END ||
			array_to_string(list_transform(range(150), x -> wl.l[1 + (hash(i * 1000 + x) %% 2000)::INTEGER]), ' ') AS body
			FROM range(%d) r(i), wl)
		SELECT (TIMESTAMP '%s' + to_microseconds(i * %d))::TIMESTAMP AS "timestamp",
			['api','web','worker','cron','db'][i %% 5 + 1] AS service,
			['info','warn','error','debug'][i %% 4 + 1] AS level,
			body AS message, 'h-' || i AS host, 'default' AS source,
			'{"k":' || (i %% 8) || ',"request_id":"r-' || i || '"}' AS attributes,
			'{"ts":' || i || ',"msg":"' || body || '"}' AS raw
		FROM b`, largeTerm, n, from.Format("2006-01-02 15:04:05"), step)
	exec(fmt.Sprintf(`COPY (SELECT %s FROM (%s)) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '%s')`, m240Cols, sel, path, duckdb.SealRowGroupBytes))
}

// m240Sealed measures a sealed segment written by write, under the
// derived sealed-read pool for size.
func m240Sealed(t *testing.T, dir, part string, size int64, write func(path string)) {
	ctx := context.Background()
	path := filepath.Join(dir, "segment.parquet")
	if !m240Exists(filepath.Join(dir, "done")) {
		_ = os.RemoveAll(dir)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		write(path)
		conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "1GB"})
		if err != nil {
			t.Fatal(err)
		}
		var rows int64
		var from, to time.Time
		if err := conn.Conn().QueryRowContext(ctx, fmt.Sprintf(`SELECT count(*), min("timestamp")::TIMESTAMP, max("timestamp")::TIMESTAMP FROM read_parquet('%s')`, path)).Scan(&rows, &from, &to); err != nil {
			t.Fatal(err)
		}
		_ = conn.Close()
		cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
		if err != nil {
			t.Fatal(err)
		}
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		from = from.Truncate(time.Hour)
		if err := cat.InsertSegment(ctx, catalog.Segment{
			ID: from.Format("200601021504"), State: catalog.StateSealed, TimeStart: from, TimeEnd: from.Add(time.Hour - time.Microsecond), RowCount: rows,
			SizeBytes: fi.Size(), LocalPath: sql.NullString{String: path, Valid: true},
			SealedAt: sql.NullTime{Time: from.Add(time.Hour), Valid: true},
		}); err != nil {
			t.Fatal(err)
		}
		_ = cat.Close()
		t.Logf("M240 fixture %s rows=%d bytes=%d written in %s", part, rows, fi.Size(), time.Since(start).Round(time.Second))
		if err := os.WriteFile(filepath.Join(dir, "done"), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	exec := query.NewExecutor(cat, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer exec.Close()
	lim := limits.DeriveSealedReads(size)
	cpus := int(math.Ceil(limits.DetectHost().CPUs))
	if cpus <= 0 {
		cpus = runtime.NumCPU()
	}
	if err := exec.SetSealedReads(query.SealedReadOptions{
		Limit: lim, EventSize: size, MaxThreads: cpus, Floor: limits.SealedReadFloor, TempDir: filepath.Join(dir, "query-tmp"),
	}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var grants []string
	defer query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		mu.Lock()
		grants = append(grants, fmt.Sprintf("%s:%dMiB/%dt", r.Form, r.Limit>>20, r.Threads))
		mu.Unlock()
		return nil
	})()
	t.Logf("M240 part=%s pool=%dMB cpus=%d", part, lim/1_000_000, cpus)
	m240Cases(t, part, exec)
	mu.Lock()
	last := grants
	if len(last) > 12 {
		last = last[len(last)-12:]
	}
	t.Logf("M240 part=%s last grants %s", part, strings.Join(last, " "))
	mu.Unlock()
	if os.Getenv("LP240_PROTO") == "1" {
		// Each case's own shared facets grant, threads and spill cap, as
		// the executor set them, then the same with no spill allowed.
		setup := func(name string) []m240Variant {
			var rec []query.StmtRecord
			restore := query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
				mu.Lock()
				rec = append(rec, r)
				mu.Unlock()
				return nil
			})
			r := m240Requests()[name]
			r.Facets = m240Facets
			if _, err := exec.Run(ctx, r); err != nil {
				t.Fatal(err)
			}
			restore()
			var got query.StmtRecord
			for _, x := range rec {
				if x.Form == "facets" {
					got = x
				}
			}
			var out []m240Variant
			for _, spill := range []int64{got.Spill, 0} {
				conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: fmt.Sprintf("%dKiB", (got.Limit+1023)/1024)})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.Close() })
				db := conn.Conn()
				for _, q := range []string{
					fmt.Sprintf("SET threads=%d", got.Threads),
					"SET temp_directory='" + filepath.Join(dir, "proto-tmp") + "'",
					fmt.Sprintf("SET max_temp_directory_size='%dKiB'", (spill+1023)/1024),
				} {
					if _, err := db.ExecContext(ctx, q); err != nil {
						t.Fatal(err)
					}
				}
				out = append(out, m240Variant{
					label: fmt.Sprintf("grant=%dMiB threads=%d spill=%dMiB", got.Limit>>20, got.Threads, spill>>20),
					run: func(q string, args ...any) (int, error) {
						rows, err := db.QueryContext(ctx, q, args...)
						if err != nil {
							return 0, err
						}
						defer rows.Close()
						k := 0
						for rows.Next() {
							k++
						}
						return k, rows.Err()
					},
				})
			}
			return out
		}
		m240Proto(t, part, fmt.Sprintf("read_parquet('%s')", path), setup)
	}
}

// m240Variant is one instance setting to time the prototype forms under.
type m240Variant struct {
	label string
	run   func(string, ...any) (int, error)
}

// m240Proto times hand-written forms of the four facets on src: today's
// statements one by one, and one statement over a materialized CTE of
// the matching rows' facet values.
func m240Proto(t *testing.T, part, src string, setup func(name string) []m240Variant) {
	from, to := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC), time.Date(2026, 5, 13, 0, 0, 0, 0, time.UTC)
	term := strings.ToLower(largeTerm)
	for _, c := range []struct {
		name  string
		where string
		args  []any
	}{
		{"term", ` WHERE "timestamp" >= ? AND "timestamp" <= ? AND (contains(LOWER(message), ?) OR contains(LOWER(raw), ?))`, []any{from, to, term, term}},
		{"all", ` WHERE "timestamp" >= ? AND "timestamp" <= ?`, []any{from, to}},
	} {
		for _, v := range setup(c.name) {
			run := v.run
			for _, forms := range []struct{ name, sql string }{
				{"search_keys", `SELECT "timestamp" FROM ` + src + c.where + ` ORDER BY "timestamp" DESC LIMIT 51`},
				{"exact_set", `SELECT GROUPING(v0), GROUPING(v1), GROUPING(v2), v0, v1, v2, COUNT(*) FROM (SELECT service AS v0, level AS v1, source AS v2 FROM ` + src + c.where + `) GROUP BY GROUPING SETS ((v0), (v1), (v2))`},
				{"host_approx", `SELECT COUNT(pv), approx_count_distinct(pv), approx_top_k(r, 200) FROM (SELECT pv, pv AS r FROM (SELECT host AS pv FROM ` + src + c.where + `) WHERE pv IS NOT NULL)`},
				{"host_exact", `SELECT v0, COUNT(*) FROM (SELECT host AS v0 FROM ` + src + c.where + `) GROUP BY GROUPING SETS ((v0))`},
				{"one_stmt", `WITH m AS MATERIALIZED (SELECT service AS v0, level AS v1, source AS v2, host AS p0 FROM ` + src + c.where + `),
				x AS (SELECT GROUPING(v0) AS g0, GROUPING(v1) AS g1, GROUPING(v2) AS g2, v0, v1, v2, COUNT(*) AS c FROM m GROUP BY GROUPING SETS ((v0), (v1), (v2))),
				a AS (SELECT COUNT(p0) AS n, approx_count_distinct(p0) AS e, approx_top_k(p0, 200) AS top FROM m WHERE p0 IS NOT NULL),
				g AS (SELECT p0, COUNT(*) AS c FROM m WHERE p0 IS NOT NULL AND (SELECT e FROM a) <= 10000 GROUP BY p0),
				k AS (SELECT p0, COUNT(*) AS c FROM m WHERE p0 IS NOT NULL AND (SELECT e FROM a) > 10000 AND p0 IN (SELECT unnest(top) FROM a) GROUP BY p0)
				SELECT 0, g0, g1, g2, v0, v1, v2, c, NULL, NULL, NULL FROM x
				UNION ALL SELECT 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, n, e, top::VARCHAR FROM a
				UNION ALL SELECT 2, NULL, NULL, NULL, p0, NULL, NULL, c, NULL, NULL, NULL FROM g
				UNION ALL SELECT 3, NULL, NULL, NULL, p0, NULL, NULL, c, NULL, NULL, NULL FROM k`},
				// The four facets and an attribute facet (attributes.request_id,
				// unique a row in the 1KB fixture).
				{"one_stmt_attr", `WITH m AS MATERIALIZED (SELECT service AS v0, level AS v1, source AS v2, host AS p0, json_extract_string(attributes, '$.request_id') AS p1 FROM ` + src + c.where + `),
				x AS (SELECT GROUPING(v0) AS g0, GROUPING(v1) AS g1, GROUPING(v2) AS g2, v0, v1, v2, COUNT(*) AS c FROM m GROUP BY GROUPING SETS ((v0), (v1), (v2))),
				a AS MATERIALIZED (SELECT COUNT(p0) AS n, approx_count_distinct(p0) AS e, approx_top_k(p0, 200) AS top FROM m WHERE p0 IS NOT NULL),
				g AS (SELECT p0, COUNT(*) AS c FROM m WHERE p0 IS NOT NULL AND (SELECT e FROM a) <= 10000 GROUP BY p0),
				k AS (SELECT p0, COUNT(*) AS c FROM m WHERE p0 IS NOT NULL AND (SELECT e FROM a) > 10000 AND p0 IN (SELECT unnest(top) FROM a) GROUP BY p0),
				a1 AS MATERIALIZED (SELECT COUNT(p1) AS n, approx_count_distinct(p1) AS e, approx_top_k(p1, 200) AS top FROM m WHERE p1 IS NOT NULL),
				g1x AS (SELECT p1, COUNT(*) AS c FROM m WHERE p1 IS NOT NULL AND (SELECT e FROM a1) <= 10000 GROUP BY p1),
				k1 AS (SELECT p1, COUNT(*) AS c FROM m WHERE p1 IS NOT NULL AND (SELECT e FROM a1) > 10000 AND p1 IN (SELECT unnest(top) FROM a1) GROUP BY p1)
				SELECT 0, g0, g1, g2, v0, v1, v2, c, NULL, NULL, NULL::VARCHAR[] FROM x
				UNION ALL SELECT 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, n, e, top FROM a
				UNION ALL SELECT 2, NULL, NULL, NULL, p0, NULL, NULL, c, NULL, NULL, NULL FROM g
				UNION ALL SELECT 3, NULL, NULL, NULL, p0, NULL, NULL, c, NULL, NULL, NULL FROM k
				UNION ALL SELECT 4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, n, e, top FROM a1
				UNION ALL SELECT 5, NULL, NULL, NULL, p1, NULL, NULL, c, NULL, NULL, NULL FROM g1x
				UNION ALL SELECT 6, NULL, NULL, NULL, p1, NULL, NULL, c, NULL, NULL, NULL FROM k1`},
				{"attr_approx", `SELECT COUNT(pv), approx_count_distinct(pv), approx_top_k(pv, 200) FROM (SELECT json_extract_string(attributes, '$.request_id') AS pv FROM ` + src + c.where + `) WHERE pv IS NOT NULL`},
			} {
				best := time.Hour
				rowsOut := 0
				var ferr error
				for i := 0; i < 3; i++ {
					st := time.Now()
					k, err := run(forms.sql, c.args...)
					if err != nil {
						ferr = err
						break
					}
					best, rowsOut = min(best, time.Since(st)), k
				}
				if ferr != nil {
					t.Logf("M240 part=%s proto case=%s %s form=%s FAIL %s", part, c.name, v.label, forms.name, m240First(ferr.Error()))
					continue
				}
				t.Logf("M240 part=%s proto case=%s %s form=%s ms=%.0f rows=%d", part, c.name, v.label, forms.name, ms(best), rowsOut)
			}
		}
	}
}

func m240First(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// m240Calib calibrates facet_scan's share of the open segment's limit
// (#240 plan R4.2): the capped statement, insertion order off (through
// QueryActiveUnordered), no spill, m holding exactly R rows, on the
// open fixture at 1, 3, 5 and 7 reader threads (EventSize 1KB, so the
// 128MB limit allows 7). R is ratio × L / w, w the values' real width:
// 16 bytes a value held inline, 16 + its length otherwise.
func m240Calib(t *testing.T, dir string, n int) {
	m240Fixture(t, dir, n)
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	type colSet struct {
		name   string
		approx []string
		width  int64
	}
	sets := []colSet{
		{"builtins", []string{"host"}, 64},
		{"attr43", []string{"host", "md5(rest) || 'abcdefghijk'"}, 64 + 16 + 43},
		{"attr4k", []string{"host", "repeat(md5(rest), 128)"}, 64 + 16 + 4096},
	}
	ratios := []float64{0.15, 0.20, 0.25, 0.30, 0.33, 0.40, 0.50}
	for _, threads := range []int{1, 3, 5, 7} {
		mgr, err := segments.New(segments.Options{
			DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB",
			Catalog: cat, Now: func() time.Time { return m240Now },
			EventSize: 1024, MaxThreads: threads, RowGroupSize: limits.RowGroupRows(1024),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		id := mgr.CurrentSegmentID()
		var th, lim string
		rows, _, err := mgr.QueryActive(ctx, id, `SELECT current_setting('threads')::VARCHAR, current_setting('memory_limit')::VARCHAR`)
		if err != nil {
			t.Fatal(err)
		}
		if rows.Next() {
			_ = rows.Scan(&th, &lim)
		}
		rows.Close()
		if rows, _, err := mgr.QueryActive(ctx, id, `SET max_temp_directory_size = '0KiB'`); err != nil {
			t.Fatalf("no spill: %v", err)
		} else {
			rows.Close()
		}
		var L int64
		var f float64
		var unit string
		if _, err := fmt.Sscanf(lim, "%f %s", &f, &unit); err != nil || unit != "MiB" {
			t.Fatalf("memory_limit %q", lim)
		}
		L = int64(f * (1 << 20))
		for _, cs := range sets {
			for _, ratio := range ratios {
				r := int64(ratio * float64(L) / float64(cs.width))
				if r > int64(n) {
					t.Logf("M240CAL threads=%s limit=%s set=%s ratio=%.2f rows=%d skip=over_fixture", th, lim, cs.name, ratio, r)
					continue
				}
				q := query.FacetScanSQLForTest("events", " WHERE level <> 'zzz'", []string{"service", "level", "source"}, cs.approx, 200, r)
				args := []any{}
				for range cs.approx {
					args = append(args, int64(10_000), int64(10_000))
				}
				var got int64
				st := time.Now()
				_, err := mgr.QueryActiveUnordered(ctx, id, func(rows *sql.Rows) error {
					got = 0
					for rows.Next() {
						var tag, fi int64
						var rr sql.NullString
						var c, e sql.NullInt64
						var top any
						if err := rows.Scan(&tag, &fi, &rr, &c, &e, &top); err != nil {
							return err
						}
						if tag == 0 {
							got = c.Int64
						}
					}
					return rows.Err()
				}, q, args...)
				res := "pass"
				if err != nil {
					res = "fail: " + strings.SplitN(err.Error(), "\n", 2)[0]
				} else if got != r {
					res = fmt.Sprintf("short m=%d", got)
				}
				t.Logf("M240CAL threads=%s limit=%s set=%s ratio=%.2f rows=%d ms=%.0f result=%s", th, lim, cs.name, ratio, r, ms(time.Since(st)), res)
			}
		}
		if err := mgr.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
