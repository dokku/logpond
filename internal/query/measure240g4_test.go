//go:build measure240

package query_test

// Gate G4 of the #240 plan: facet_scan where it is large or must not
// run. Each case runs a request with facet_scan (the branch) and with
// today's separate statements (SetFacetScanOffForTest, the code main
// runs), best of three, and logs the facet statements each ran, the
// facet time, the peak size of the spill folder, and whether the
// facets are equal. Parts (LP240_PARTS): g4a (a sealed 1KB hour of
// 3.6M short rows with attribute and promoted facets, with and without
// a term, and with spill not allowed), g4c (an open hour of 3.6M short
// rows at S = 1KB on 7 threads: unfiltered, a term, and a core filter
// matching half the rows), g4d (four 1KB-valued facets, unfiltered, at
// a 64MB pool), g4f (a probe: 2KB attribute values on every row of the
// open segment, a term on half of them) and g4g (the open 2KB fixture
// with a body filter matching just over B rows spread evenly).

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

func TestMeasure240G4(t *testing.T) {
	root := os.Getenv("LP240_DIR")
	if root == "" {
		t.Skip("set LP240_DIR")
	}
	for _, p := range strings.Split(os.Getenv("LP240_PARTS"), ",") {
		switch p {
		case "g4a":
			m240G4a(t, filepath.Join(root, "g4a"))
		case "g4c":
			m240G4c(t, filepath.Join(root, "g4c"))
		case "g4d":
			m240G4d(t, filepath.Join(root, "g4d"))
		case "g4f":
			m240G4f(t, filepath.Join(root, "g4f"))
		case "g4g":
			m240G4g(t, filepath.Join(root, "open-600000"))
		case "":
		default:
			t.Fatalf("unknown part %q", p)
		}
	}
}

// dirBytes is the bytes of the files under the folders matching glob.
func dirBytes(glob string) int64 {
	var n int64
	dirs, _ := filepath.Glob(glob)
	for _, d := range dirs {
		_ = filepath.WalkDir(d, func(_ string, e fs.DirEntry, err error) error {
			if err == nil && !e.IsDir() {
				if fi, err := e.Info(); err == nil {
					n += fi.Size()
				}
			}
			return nil
		})
	}
	return n
}

// m240Run is one request's best of three runs.
type m240Run struct {
	facetMs int64
	forms   string
	spill   int64
	facets  map[string]query.FacetResult
}

// m240Best runs req three times after a warm-up and returns the
// fastest run's facet time, the forms of the last run, and the largest
// spill seen across the runs, polling spillGlob every 20ms.
func m240Best(t *testing.T, exec *query.Executor, req query.Request, spillGlob string, off bool) m240Run {
	t.Helper()
	ctx := context.Background()
	defer query.SetFacetScanOffForTest(off)()
	var mu sync.Mutex
	var forms []string
	defer query.SetFacetStmtHookForTest(func(_, form string) error {
		mu.Lock()
		forms = append(forms, form)
		mu.Unlock()
		return nil
	})()
	var peak atomic.Int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			if n := dirBytes(spillGlob); n > peak.Load() {
				peak.Store(n)
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
	}()
	if _, err := exec.Run(ctx, req); err != nil {
		t.Fatalf("warm-up: %v", err)
	}
	best := m240Run{facetMs: 1 << 40}
	for i := 0; i < 3; i++ {
		mu.Lock()
		forms = nil
		mu.Unlock()
		resp, err := exec.Run(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		best.forms = m240Compact(forms)
		mu.Unlock()
		if resp.Stats.FacetDurationMs < best.facetMs {
			best.facetMs = resp.Stats.FacetDurationMs
		}
		best.facets = resp.Facets
	}
	best.spill = peak.Load()
	return best
}

// m240Compact writes forms as form×count in order of first use.
func m240Compact(forms []string) string {
	var order []string
	n := map[string]int{}
	for _, f := range forms {
		if n[f] == 0 {
			order = append(order, f)
		}
		n[f]++
	}
	var out []string
	for _, f := range order {
		out = append(out, fmt.Sprintf("%s×%d", f, n[f]))
	}
	return strings.Join(out, ",")
}

// m240Same reports whether two facet results agree: equal, or for an
// approximate facet over tied counts, equal in everything but which
// tied values are listed.
func m240Same(a, b map[string]query.FacetResult) string {
	if reflect.DeepEqual(a, b) {
		return "equal"
	}
	var diff []string
	for name, x := range a {
		y := b[name]
		if reflect.DeepEqual(x, y) {
			continue
		}
		if x.Approximate && y.Approximate && x.DistinctEstimate == y.DistinctEstimate && x.SampleSegments == y.SampleSegments &&
			len(x.Values) == len(y.Values) && reflect.DeepEqual(m240Counts(x), m240Counts(y)) {
			diff = append(diff, name+":tied-values")
			continue
		}
		diff = append(diff, name+":DIFFERENT")
	}
	sort.Strings(diff)
	return strings.Join(diff, ",")
}

func m240Counts(f query.FacetResult) []int64 {
	var c []int64
	for _, v := range f.Values {
		c = append(c, v.Count)
	}
	sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
	return c
}

// m240Case runs one G4 case both ways and logs it.
func m240Case(t *testing.T, label string, exec *query.Executor, req query.Request, spillGlob string) (on, off m240Run) {
	t.Helper()
	off = m240Best(t, exec, req, spillGlob, true)
	on = m240Best(t, exec, req, spillGlob, false)
	t.Logf("M240G4 case=%s on_facet_ms=%d off_facet_ms=%d on_forms=[%s] off_forms=[%s] on_spill=%d off_spill=%d facets=%s",
		label, on.facetMs, off.facetMs, on.forms, off.forms, on.spill, off.spill, m240Same(on.facets, off.facets))
	for name, f := range on.facets {
		if f.Unavailable != "" {
			t.Logf("M240G4 case=%s facet %s unavailable: %s", label, name, f.Unavailable)
		}
	}
	return on, off
}

var m240G4Facets = []query.FacetSpec{
	{Name: "service", Field: "service", CardinalityCap: 100},
	{Name: "level", Field: "level", CardinalityCap: 10},
	{Name: "host", Field: "host", CardinalityCap: 50},
	{Name: "source", Field: "source", CardinalityCap: 50},
	{Name: "rid", Field: "attributes.request_id", CardinalityCap: 50},
	{Name: "url", Field: "attributes.url", CardinalityCap: 50},
}

var m240Status = promote.Field{Name: "attributes.status", Type: promote.TypeNumber}

// m240G4a: a sealed 1KB hour of 3.6M short rows, under the 1KB pool.
func m240G4a(t *testing.T, dir string) {
	const n = 3_600_000
	write := func(path string) {
		ctx := context.Background()
		conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "4GB"})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		db := conn.Conn()
		from := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
		step := int64(time.Hour/time.Microsecond) / n
		// The term in 0.5% of the rows; request_id 36 bytes, unique; url
		// about 100 bytes, 1,000 values; status a promoted number.
		sel := fmt.Sprintf(`SELECT (TIMESTAMP '%s' + to_microseconds(i * %d))::TIMESTAMPTZ AS "timestamp",
			['api','web','worker','cron','db'][i %% 5 + 1] AS service,
			['info','warn','error','debug'][i %% 4 + 1] AS level,
			'req ' || i || CASE WHEN i %% 200 = 0 THEN ' %s' ELSE '' END || ' done in ' || (i %% 997) || 'ms' AS message,
			'h-' || (i %% 50) AS host, 'default' AS source,
			CAST('{"request_id":"' || md5(i::VARCHAR)[1:32] || '-r' || lpad((i %% 100)::VARCHAR, 2, '0') || '","url":"/api/v1/' || repeat('segment/', 10) || (i %% 1000) || '","status":' || [200, 201, 204, 301, 404, 500, 503][i %% 7 + 1] || '}' AS JSON) AS attributes,
			'{"msg":"req ' || i || '"}' AS raw,
			[200, 201, 204, 301, 404, 500, 503][i %% 7 + 1]::DOUBLE AS "attributes.status"
			FROM range(%d) r(i)`, from.Format("2006-01-02 15:04:05"), step, largeTerm, n)
		for _, q := range []string{"SET threads=4", "SET preserve_insertion_order=false",
			fmt.Sprintf(`COPY (%s) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '%s')`, sel, path, duckdb.SealRowGroupBytes)} {
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	exec, cleanup := m240SealedExec(t, dir, "g4a", 1024, write)
	defer cleanup()
	set := promote.NewSet([]promote.Field{m240Status})
	exec.SetPromoted(set)
	facets := append(append([]query.FacetSpec{}, m240G4Facets...), query.FacetSpec{Name: "status", Field: "attributes.status", CardinalityCap: 50})
	reqs := m240Requests()
	spill := filepath.Join(dir, "query-tmp", "*")
	for _, name := range []string{"term", "all"} {
		req := reqs[name]
		req.Facets = facets
		m240Case(t, "g4a-"+name, exec, req, spill)
	}
	// Spill not allowed.
	lim := limits.DeriveSealedReads(1024)
	if err := exec.SetSealedReads(query.SealedReadOptions{
		Limit: lim, EventSize: 1024, MaxThreads: 10, Floor: limits.SealedReadFloor, TempDir: filepath.Join(dir, "query-tmp"),
		SpillAllowed: func() bool { return false },
	}); err != nil {
		t.Fatal(err)
	}
	req := reqs["term"]
	req.Facets = facets
	m240Case(t, "g4b-term-nospill", exec, req, spill)
}

// m240SealedExec writes a sealed fixture with write once and returns an
// executor over it with the derived pool for size.
func m240SealedExec(t *testing.T, dir, part string, size int64, write func(path string)) (*query.Executor, func()) {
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
		var from time.Time
		if err := conn.Conn().QueryRowContext(ctx, fmt.Sprintf(`SELECT count(*), min("timestamp")::TIMESTAMP FROM read_parquet('%s')`, path)).Scan(&rows, &from); err != nil {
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
		t.Logf("M240G4 fixture %s rows=%d bytes=%d written in %s", part, rows, fi.Size(), time.Since(start).Round(time.Second))
		if err := os.WriteFile(filepath.Join(dir, "done"), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	lim := limits.DeriveSealedReads(size)
	if err := exec.SetSealedReads(query.SealedReadOptions{
		Limit: lim, EventSize: size, MaxThreads: 10, Floor: limits.SealedReadFloor, TempDir: filepath.Join(dir, "query-tmp"),
	}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var grants []string
	restore := query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		if r.Form == "facets" {
			mu.Lock()
			grants = append(grants, fmt.Sprintf("%dMiB/%dt/spill%dMiB", r.Limit>>20, r.Threads, r.Spill>>20))
			mu.Unlock()
		}
		return nil
	})
	t.Logf("M240G4 part=%s pool=%dMB", part, lim/1_000_000)
	return exec, func() {
		restore()
		mu.Lock()
		last := grants
		if len(last) > 6 {
			last = last[len(last)-6:]
		}
		t.Logf("M240G4 part=%s last facets grants %s", part, strings.Join(last, " "))
		mu.Unlock()
		exec.Close()
		_ = cat.Close()
	}
}

// m240OpenMgr opens dir's open segment at the 128MB limit, events of
// size bytes, threads at most maxThreads, writing n events made by mk
// first when the fixture is not there.
func m240OpenMgr(t *testing.T, dir string, size int64, maxThreads, n int, mk func(i int) ingest.Event) (*catalog.Catalog, *segments.Manager) {
	ctx := context.Background()
	fresh := !m240Exists(filepath.Join(dir, "done"))
	if fresh {
		_ = os.RemoveAll(dir)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return m240Now },
		EventSize: size, MaxThreads: maxThreads, RowGroupSize: limits.RowGroupRows(size),
	})
	if err != nil {
		t.Fatal(err)
	}
	if fresh {
		start := time.Now()
		const batch = 5000
		for b := 0; b < n; b += batch {
			evs := make([]ingest.Event, 0, batch)
			for i := b; i < min(b+batch, n); i++ {
				ev := mk(i)
				ev.Timestamp = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Hour / time.Duration(n))
				evs = append(evs, ev)
			}
			if err := mgr.Flush(ctx, evs); err != nil {
				t.Fatal(err)
			}
		}
		if err := mgr.Close(); err != nil {
			t.Fatal(err)
		}
		t.Logf("M240G4 fixture %s events=%d written in %s", dir, n, time.Since(start).Round(time.Second))
		if err := os.WriteFile(filepath.Join(dir, "done"), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
		mgr, err = segments.New(segments.Options{
			DataDir: dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "128MB",
			Catalog: cat, Now: func() time.Time { return m240Now },
			EventSize: size, MaxThreads: maxThreads, RowGroupSize: limits.RowGroupRows(size),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	id := mgr.CurrentSegmentID()
	rows, _, err := mgr.QueryActive(ctx, id, `SELECT current_setting('threads')::VARCHAR, current_setting('memory_limit')::VARCHAR`)
	if err != nil {
		t.Fatal(err)
	}
	var th, lim string
	if rows.Next() {
		_ = rows.Scan(&th, &lim)
	}
	rows.Close()
	t.Logf("M240G4 open %s threads=%s memory_limit=%s", dir, th, lim)
	return cat, mgr
}

// m240ShortEvent is a short open-segment event: two levels, the term
// in 1%.
func m240ShortEvent(i int) ingest.Event {
	msg := fmt.Sprintf("req %d done in %dms", i, i%997)
	if i%100 == 0 {
		msg += " " + largeTerm
	}
	return ingest.Event{
		Service: []string{"api", "web", "worker", "cron", "db"}[i%5], Level: []string{"info", "warn"}[i%2],
		Source: "default", Host: fmt.Sprintf("h-%d", i%50), Message: msg, Rest: msg,
		Attributes: map[string]any{
			"request_id": fmt.Sprintf("%032x-r%02d", i, i%100),
			"url":        fmt.Sprintf("/api/v1/%s%d", strings.Repeat("segment/", 10), i%1000),
		},
	}
}

// m240G4c: an open hour of 3.6M short rows at S = 1KB, 7 threads.
func m240G4c(t *testing.T, dir string) {
	cat, mgr := m240OpenMgr(t, dir, 1024, 7, 3_600_000, m240ShortEvent)
	defer cat.Close()
	defer mgr.Close()
	exec := query.NewExecutor(cat, mgr, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer exec.Close()
	spill := filepath.Join(dir, "segments", "active", "*.tmp")
	reqs := m240Requests()
	builtins := m240G4Facets[:4]
	all := reqs["all"]
	all.Facets = m240G4Facets
	m240Case(t, "g4c-all", exec, all, spill)
	term := reqs["term"]
	term.Facets = builtins
	m240Case(t, "g4c'-term-builtins", exec, term, spill)
	term.Facets = m240G4Facets
	m240Case(t, "g4c'-term-attributes", exec, term, spill)
	core := all
	core.Facets = builtins
	core.Filter = query.Leaf{Field: "level", Op: query.OpEq, Value: "info"}
	m240Case(t, "g4e-level-info", exec, core, spill)
}

// m240G4d: four 1KB-valued facets over 9,000 rows, unfiltered, at a
// 64MB pool.
func m240G4d(t *testing.T, dir string) {
	write := func(path string) {
		ctx := context.Background()
		conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "1GB"})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := conn.Conn().ExecContext(ctx, "SET preserve_insertion_order=false"); err != nil {
			t.Fatal(err)
		}
		v := func(k string) string {
			return fmt.Sprintf(`"%s":"' || lpad(i::VARCHAR, 5, '0') || '-%s' || repeat('v', 1000) || '"`, k, k)
		}
		sel := fmt.Sprintf(`SELECT (TIMESTAMP '2026-05-12 10:00:00' + to_microseconds(i * 400000))::TIMESTAMPTZ AS "timestamp",
			'api' AS service, 'info' AS level, 'm' || i AS message, '' AS host, 'default' AS source,
			CAST('{%s,%s,%s,%s}' AS JSON) AS attributes, 'm' || i AS raw FROM range(9000) r(i)`, v("a"), v("b"), v("c"), v("d"))
		if _, err := conn.Conn().ExecContext(ctx, fmt.Sprintf(`COPY (%s) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', ROW_GROUP_SIZE_BYTES '%s')`, sel, path, duckdb.SealRowGroupBytes)); err != nil {
			t.Fatal(err)
		}
	}
	exec, cleanup := m240SealedExec(t, dir, "g4d", 1024, write)
	defer cleanup()
	if err := exec.SetSealedReads(query.SealedReadOptions{Limit: 64_000_000, EventSize: 1024, MaxThreads: 1, Floor: 64_000_000, TempDir: filepath.Join(dir, "query-tmp")}); err != nil {
		t.Fatal(err)
	}
	req := m240Requests()["all"]
	for _, k := range []string{"a", "b", "c", "d"} {
		req.Facets = append(req.Facets, query.FacetSpec{Name: k, Field: "attributes." + k, CardinalityCap: 50})
	}
	m240Case(t, "g4d-all", exec, req, filepath.Join(dir, "query-tmp", "*"))
}

// m240G4f: a probe, not a gate. 200,000 open events whose attribute
// value is about 2 × S, a term on half of them, S = 1KB on 7 threads.
func m240G4f(t *testing.T, dir string) {
	long := strings.Repeat("x", 2000)
	cat, mgr := m240OpenMgr(t, dir, 1024, 7, 200_000, func(i int) ingest.Event {
		msg := fmt.Sprintf("req %d", i)
		if i%2 == 0 {
			msg += " " + largeTerm
		}
		return ingest.Event{Service: "api", Level: "info", Source: "default", Message: msg, Rest: msg,
			Attributes: map[string]any{"v": fmt.Sprintf("%06d-%s", i, long)}}
	})
	defer cat.Close()
	defer mgr.Close()
	exec := query.NewExecutor(cat, mgr, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer exec.Close()
	req := m240Requests()["term"]
	req.Facets = []query.FacetSpec{{Name: "service", Field: "service", CardinalityCap: 10}, {Name: "v", Field: "attributes.v", CardinalityCap: 50}}
	m240Case(t, "g4f-probe", exec, req, filepath.Join(dir, "segments", "active", "*.tmp"))
}

// m240G4g: the open 2KB fixture with a filter on message matching
// just over B of its 600,000 rows, spread evenly: the capped scan
// reads nearly every body before it reaches B + 1.
func m240G4g(t *testing.T, dir string) {
	ctx := context.Background()
	m240Fixture(t, dir, 600_000)
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	mgr := m240Manager(t, dir, cat)
	defer mgr.Close()
	if _, err := mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	id := mgr.CurrentSegmentID()
	// B for the four built-ins (w = 4 × 48) at the open limit.
	var lim string
	rows, _, err := mgr.QueryActive(ctx, id, `SELECT current_setting('memory_limit')::VARCHAR`)
	if err != nil {
		t.Fatal(err)
	}
	if rows.Next() {
		_ = rows.Scan(&lim)
	}
	rows.Close()
	var mib float64
	if _, err := fmt.Sscanf(lim, "%f MiB", &mib); err != nil {
		t.Fatalf("memory_limit %q", lim)
	}
	b := int64(mib*(1<<20)) / query.FacetScanShare() / 192
	// Three-letter terms in message (base64 text, matched without case):
	// add terms until the matches pass 1.1 × B.
	terms := []string{"abc", "def", "ghi", "jkl", "mno", "pqr", "stu", "vwx"}
	var leaves []query.Node
	var conds []string
	var matches int64
	for _, term := range terms {
		leaves = append(leaves, query.Leaf{Field: "message", Op: query.OpContains, Value: term})
		conds = append(conds, fmt.Sprintf("contains(lower(message), '%s')", term))
		rows, _, err := mgr.QueryActive(ctx, id, "SELECT count(*) FROM events WHERE "+strings.Join(conds, " OR "))
		if err != nil {
			t.Fatal(err)
		}
		if rows.Next() {
			_ = rows.Scan(&matches)
		}
		rows.Close()
		if float64(matches) >= 1.1*float64(b) {
			break
		}
	}
	t.Logf("M240G4 case=g4g B=%d matches=%d terms=%d (B + 1 is reached about %.0f%% through the segment)", b, matches, len(leaves), 100*float64(b+1)/float64(matches))
	exec := query.NewExecutor(cat, mgr, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer exec.Close()
	req := m240Requests()["all"]
	req.Filter = query.Group{Op: query.OpOr, Children: leaves}
	alone := req
	st := time.Now()
	if _, err := exec.Run(ctx, alone); err != nil {
		t.Fatal(err)
	}
	searchMs := time.Since(st)
	for i := 0; i < 2; i++ {
		st = time.Now()
		if _, err := exec.Run(ctx, alone); err != nil {
			t.Fatal(err)
		}
		searchMs = min(searchMs, time.Since(st))
	}
	t.Logf("M240G4 case=g4g search_alone_ms=%.0f", ms(searchMs))
	req.Facets = m240Facets
	m240Case(t, "g4g-worst", exec, req, filepath.Join(dir, "segments", "active", "*.tmp"))
}
