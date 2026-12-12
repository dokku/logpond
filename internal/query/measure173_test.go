//go:build measure173

package query_test

// The sealed-read measurement harness (#173): each read path through the
// real Executor, one child process per path, peak RSS from the child's
// rusage, on generated fixtures. It is behind the measure173 build tag,
// so `go test ./...` and CI skip it; check it compiles with
// `go vet -tags measure173 ./internal/query`. See docs/soak-test.md
// ("Measuring sealed reads") for how to run it on a droplet with
// deploy/soak/measure173.sh. Run by hand with:
//
//	LP173_MEASURE=32kb|1kb LP173_DIR=<dir> go test -tags measure173 ./internal/query -run '^TestMeasure173$' -v -timeout 6h
//
// LP173_BUILD_ONLY=1 only writes the fixtures; LP173_UNBOUNDED=1 leaves
// the executor without a sealed-read pool, as before #173.
//
// Fixtures are kept in LP173_DIR between runs. Each one's done file
// holds a fingerprint of the generator that wrote it (its code here,
// the internal/catalog and internal/storage/duckdb sources and the
// DuckDB version) and its shape (m173Stamp); a fixture with another
// fingerprint is written again. LP173_REGENERATE=1 writes every fixture
// again; LP173_REUSE=1 takes any finished fixture as it is and fails on
// a missing one, so that a tree whose generator differs measures the
// fixtures another tree wrote. Setting both is an error. A measured
// tree opens a fixture's catalog.db with its own catalog code, which
// applies that tree's migrations to the kept fixture.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	goparser "go/parser"
	"go/token"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

type m173Case struct {
	Dir, Shape, Path string
	Size             int64
	Pages            int
}

func TestMeasure173(t *testing.T) {
	part := os.Getenv("LP173_MEASURE")
	if part == "" {
		t.Skip("set LP173_MEASURE")
	}
	root := os.Getenv("LP173_DIR")
	if root == "" {
		// The fixtures would land in the package folder, and stale ones
		// are removed: refuse rather than write there.
		t.Fatal("set LP173_DIR to the folder for the fixtures")
	}
	paths := []string{"search_term", "search_all", "search_attr", "facets_core", "facet_request_id", "histogram", "count", "export_ndjson", "export_csv", "sampler"}
	switch part {
	case "32kb":
		shapes := []struct {
			name  string
			size  int
			attrs bool
		}{{"8kb-msg-12rg", 8192, false}, {"32kb-msg-12rg", 32768, false}, {"32kb-attrs-12rg", 32768, true}}
		for _, s := range shapes {
			s0Large(t, filepath.Join(root, "s0-"+s.name), s.size, 12*2048, s.attrs)
		}
		if os.Getenv("LP173_BUILD_ONLY") != "" {
			return
		}
		for _, s := range shapes {
			for _, p := range paths {
				m173Child(t, m173Case{Dir: filepath.Join(root, "s0-"+s.name), Shape: s.name, Path: p, Size: int64(s.size)})
			}
		}
	case "1kb":
		hour := filepath.Join(root, "s0-1kb-hour")
		day := filepath.Join(root, "s0-1kb-day")
		s0Small(t, hour, 1, 3_600_000)
		s0Small(t, day, 24, 60_000)
		if os.Getenv("LP173_BUILD_ONLY") != "" {
			return
		}
		for _, p := range paths {
			m173Child(t, m173Case{Dir: hour, Shape: "1kb-hour", Path: p, Size: 1024})
		}
		for _, d := range []struct{ name, dir string }{{"24h-demodata", day}, {"1h-full", hour}} {
			for _, page := range []string{"page_term", "page_all", "page_attr"} {
				for _, n := range []int{1, 2} {
					m173Child(t, m173Case{Dir: d.dir, Shape: d.name, Path: page, Size: 1024, Pages: n})
				}
			}
		}
	}
}

func m173Child(t *testing.T, c m173Case) {
	b, _ := json.Marshal(c)
	cmd := exec.Command(os.Args[0], "-test.run=^TestMeasure173Child$", "-test.v", "-test.timeout=2h")
	cmd.Env = append(os.Environ(), "LP173_MCHILD="+string(b), "LP173_MEASURE=")
	out, _ := cmd.Output()
	var rss int64
	if cmd.ProcessState != nil {
		if ru, ok := cmd.ProcessState.SysUsage().(*syscall.Rusage); ok {
			rss = ru.Maxrss
			if runtime.GOOS == "linux" {
				rss *= 1024
			}
		}
	}
	res := "child crashed: " + m173LastLines(string(out), 4)
	if i := strings.Index(string(out), "M173RESULT "); i >= 0 {
		res = string(out[i+len("M173RESULT "):])
		res = res[:strings.IndexByte(res, '\n')]
	}
	t.Logf("M173 shape=%s path=%s pages=%d peak_rss=%dMiB %s", c.Shape, c.Path, c.Pages, rss>>20, res)
}

func TestMeasure173Child(t *testing.T) {
	raw := os.Getenv("LP173_MCHILD")
	if raw == "" {
		t.Skip("child only")
	}
	var c m173Case
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("M173RESULT %s\n", m173Run(t, c))
}

func m173Run(t *testing.T, c m173Case) string {
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(c.Dir, "catalog.db"), nil)
	if err != nil {
		return "ERR " + err.Error()
	}
	defer cat.Close()
	e := query.NewExecutor(cat, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mode := measureSetup(e, c.Size, filepath.Join(filepath.Dir(c.Dir), "query-tmp"))
	segs, _ := cat.ListSegments(ctx)
	from, to := segs[0].TimeStart, segs[0].TimeEnd
	for _, s := range segs {
		if s.TimeStart.Before(from) {
			from = s.TimeStart
		}
		if s.TimeEnd.After(to) {
			to = s.TimeEnd
		}
	}
	base := query.Request{From: from, To: to.Add(time.Microsecond), Limit: 50, FacetSampleSize: 24, MaxTimeRange: 48 * time.Hour}
	term, all, attr := base, base, base
	term.Search = "needle173"
	if pr, err := parser.Parse("@k:3"); err == nil {
		attr.Filter = pr.Filter
	}
	start := time.Now()
	n := 0
	var runErr error
	switch c.Path {
	case "search_term", "search_all", "search_attr":
		req := map[string]query.Request{"search_term": term, "search_all": all, "search_attr": attr}[c.Path]
		resp, err := e.Run(ctx, req)
		n, runErr = len(resp.Events), err
		mode += m173RespNotes(resp)
	case "facets_core", "facet_request_id":
		req := term
		if c.Path == "facets_core" {
			for _, f := range []string{"service", "level", "host", "source"} {
				req.Facets = append(req.Facets, query.FacetSpec{Name: f, Field: f, CardinalityCap: 50})
			}
		} else {
			req = all
			req.Facets = []query.FacetSpec{{Name: "r", Field: "attributes.request_id", CardinalityCap: 50}}
		}
		resp, err := e.Run(ctx, req)
		runErr = err
		for _, fr := range resp.Facets {
			n += len(fr.Values)
		}
		mode += m173RespNotes(resp)
	case "histogram":
		h, err := e.Histogram(ctx, term)
		n, runErr = int(h.Total), err
	case "count":
		got, _, _, _, err := e.Count(ctx, term, 10001)
		n, runErr = int(got), err
	case "export_ndjson", "export_csv":
		req := all
		req.Limit = 50_000
		req.Sort = []query.SortKey{{Field: "timestamp", Order: "desc"}}
		x, err := e.PrepareExport(ctx, req)
		if err != nil {
			runErr = err
			break
		}
		if c.Path == "export_csv" {
			runErr = x.EachAttributes(ctx, func(query.ResultEvent) error { return nil })
		}
		if runErr == nil {
			n, runErr = x.Stream(ctx, query.StreamAll, func(query.ResultEvent) error { return nil })
		}
		x.Close()
	case "sampler":
		s, err := e.SamplePromoteFit(ctx, "attributes.k", 2000, 24)
		n, runErr = s.Sampled, err
		if s.Partial {
			mode += " partial"
		}
	case "page_term", "page_all", "page_attr":
		req := map[string]query.Request{"page_term": term, "page_all": all, "page_attr": attr}[c.Path]
		var wg sync.WaitGroup
		durs := make([]time.Duration, c.Pages)
		errs := make([]error, c.Pages)
		for i := 0; i < c.Pages; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				s := time.Now()
				errs[i] = m173Page(ctx, e, req)
				durs[i] = time.Since(s)
			}(i)
		}
		wg.Wait()
		var parts []string
		for i := range durs {
			parts = append(parts, fmt.Sprintf("%.2fs", durs[i].Seconds()))
			if errs[i] != nil && runErr == nil {
				runErr = errs[i]
			}
		}
		mode += " pages=" + strings.Join(parts, ",")
	}
	el := time.Since(start).Seconds()
	if runErr != nil {
		return fmt.Sprintf("FAIL %s %s t=%.2fs", mode, m173OneLine(runErr.Error(), 160), el)
	}
	return fmt.Sprintf("ok %s n=%d t=%.2fs", mode, n, el)
}

// m173Page is one search page load: the search with the four built-in
// facets, the histogram, the count and two value suggestions, at once.
func m173Page(ctx context.Context, e *query.Executor, req query.Request) error {
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	do := func(f func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f(); err != nil {
				errs <- err
			}
		}()
	}
	do(func() error {
		r := req
		for _, f := range []string{"service", "level", "host", "source"} {
			r.Facets = append(r.Facets, query.FacetSpec{Name: f, Field: f, CardinalityCap: 50})
		}
		_, err := e.Run(ctx, r)
		return err
	})
	do(func() error { _, err := e.Histogram(ctx, req); return err })
	do(func() error { _, _, _, _, err := e.Count(ctx, req, 10001); return err })
	for i := 0; i < 2; i++ {
		do(func() error {
			r := req
			r.Limit = 1
			r.Facets = []query.FacetSpec{{Name: "_suggest", Field: "host", CardinalityCap: 11}}
			_, err := e.Run(ctx, r)
			return err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		return err
	}
	return nil
}

var _ = sql.ErrNoRows

// measureSetup gives the executor the derived pool for the fixture's
// event size, threads capped at the container's CPUs, as main.go does;
// with LP173_UNBOUNDED set it leaves the executor without a pool.
func measureSetup(e *query.Executor, size int64, tmp string) string {
	if os.Getenv("LP173_UNBOUNDED") != "" {
		return "unbounded"
	}
	lim := limits.DeriveSealedReads(size)
	cpus := int(math.Ceil(limits.DetectHost().CPUs))
	if cpus <= 0 {
		cpus = runtime.NumCPU()
	}
	if err := e.SetSealedReads(query.SealedReadOptions{
		Limit: lim, EventSize: size, MaxThreads: cpus, Floor: limits.SealedReadFloor, TempDir: tmp,
	}); err != nil {
		return "setup failed: " + err.Error()
	}
	return fmt.Sprintf("pool=%dMB cpus=%d", lim/1_000_000, cpus)
}

func m173RespNotes(resp query.Response) string {
	var notes []string
	if len(resp.TooLarge) > 0 {
		notes = append(notes, fmt.Sprintf("too_large=%d", len(resp.TooLarge)))
	}
	for name, fr := range resp.Facets {
		if fr.Approximate {
			notes = append(notes, name+":approx")
		}
		if fr.Unavailable != "" {
			notes = append(notes, name+":"+fr.Unavailable)
		}
	}
	sort.Strings(notes)
	if len(notes) == 0 {
		return ""
	}
	return " " + strings.Join(notes, ",")
}

var s0Hour = time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)

const s0Cols = `CAST("timestamp" AS TIMESTAMPTZ) AS "timestamp", service, level, message, host, source, CAST(attributes AS JSON) AS attributes, raw`

func s0Exec(t *testing.T, db *sql.Conn, q string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", m173OneLine(q, 200), err)
	}
}

// s0Register adds a sealed segment row for path.
func s0Register(t *testing.T, cat *catalog.Catalog, id, path string, from, to time.Time, rows int64) {
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.InsertSegment(context.Background(), catalog.Segment{
		ID: id, State: catalog.StateSealed, TimeStart: from, TimeEnd: to, RowCount: rows,
		SizeBytes: fi.Size(), LocalPath: sql.NullString{String: path, Valid: true},
		SealedAt: sql.NullTime{Time: to, Valid: true},
	}); err != nil {
		t.Fatal(err)
	}
}

// s0Small writes hours sealed segments of rows 1KB events each into
// dir: random-word filler like loadgen's default (150 words a message
// from a 2,000-word vocabulary), raw holding the message as JSON, a
// unique host, request_id and message per row, the term in 1%.
func s0Small(t *testing.T, dir string, hours, rows int) { s0SmallW(t, dir, hours, rows, 150) }

// s0SmallW is s0Small with words words a message (150 is about 1KB,
// 600 about 4KB).
func s0SmallW(t *testing.T, dir string, hours, rows, words int) {
	stamp, kept := m173Kept(t, dir, fmt.Sprintf("s0SmallW hours=%d rows=%d words=%d", hours, rows, words))
	if kept {
		return
	}
	ctx := context.Background()
	if err := os.MkdirAll(filepath.Join(dir, "sealed"), 0o755); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "4GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	s0Exec(t, db, "SET threads=1")
	s0Exec(t, db, "SET preserve_insertion_order=false")
	s0Exec(t, db, "CREATE TABLE words (id INTEGER, w VARCHAR)")
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 2000; i++ {
		b := make([]byte, 2+r.Intn(9))
		for j := range b {
			b[j] = byte('a' + r.Intn(26))
		}
		s0Exec(t, db, "INSERT INTO words VALUES (?, ?)", i, string(b))
	}
	for h := 0; h < hours; h++ {
		from := s0Hour.Add(time.Duration(h-hours+1) * time.Hour)
		path := filepath.Join(dir, "sealed", fmt.Sprintf("segment-%s.parquet", from.Format("200601021504")))
		step := int64(time.Hour/time.Microsecond) / int64(rows)
		sel := fmt.Sprintf(`WITH wl AS (SELECT list(w ORDER BY id) AS l FROM words),
		b AS (SELECT i, 'req ' || i || CASE WHEN i %% 100 = 0 THEN ' needle173 ' ELSE ' ' END ||
			array_to_string(list_transform(range(%d), x -> wl.l[1 + (hash(i * 1000 + x + %d) %% 2000)::INTEGER]), ' ') AS body
			FROM range(%d) r(i), wl)
		SELECT
			(TIMESTAMP '%s' + to_microseconds(i * %d))::TIMESTAMP AS "timestamp",
			['api','web','worker','cron','db'][i %% 5 + 1] AS service,
			['info','warn','error','debug'][i %% 4 + 1] AS level,
			body AS message,
			'h-' || i AS host, 'default' AS source,
			'{"k":' || (i %% 8) || ',"request_id":"r-' || i || '","user":"u' || (i %% 1000) || '"}' AS attributes,
			'{"ts":' || i || ',"level":"info","msg":"' || body || '"}' AS raw
		FROM b`, words, h*100_000_000, rows, from.Format("2006-01-02 15:04:05"), step)
		s0Exec(t, db, fmt.Sprintf(`COPY (SELECT %s FROM (%s)) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '8MB')`, s0Cols, sel, path))
		s0Register(t, cat, from.Format("200601021504"), path, from, from.Add(time.Hour-time.Microsecond), int64(rows))
	}
	if err := os.WriteFile(filepath.Join(dir, "done"), []byte(stamp), 0o644); err != nil {
		t.Fatal(err)
	}
}

// s0Large writes one sealed segment of rows events of size bytes,
// random bodies in message (or attributes.pad) and raw.
func s0Large(t *testing.T, dir string, size, rows int, attrs bool) {
	stamp, kept := m173Kept(t, dir, fmt.Sprintf("s0Large size=%d rows=%d attrs=%t", size, rows, attrs))
	if kept {
		return
	}
	ctx := context.Background()
	if err := os.MkdirAll(filepath.Join(dir, "sealed"), 0o755); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "8GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	s0Exec(t, db, "SET threads=1")
	s0Exec(t, db, "SET preserve_insertion_order=false")
	s0Exec(t, db, `CREATE TABLE ev ("timestamp" TIMESTAMP, service VARCHAR, level VARCHAR, message VARCHAR, host VARCHAR, source VARCHAR, attributes VARCHAR, raw VARCHAR)`)
	r := rand.New(rand.NewSource(int64(size)))
	for i := 0; i < rows; i++ {
		body := randomText(r, size-200)
		if i%100 == 0 {
			body = body[:100] + " needle173 " + body[111:]
		}
		msg, at := body, fmt.Sprintf(`{"k":%d,"user":"u%d"}`, i%8, i%5)
		if attrs {
			pad, _ := json.Marshal(body)
			msg, at = fmt.Sprintf("m%d", i), fmt.Sprintf(`{"k":%d,"user":"u%d","pad":%s}`, i%8, i%5, pad)
		}
		s0Exec(t, db, "INSERT INTO ev VALUES (?, ?, ?, ?, ?, 'default', ?, ?)",
			s0Hour.Add(time.Duration(i)*time.Hour/time.Duration(rows)), []string{"api", "web", "worker"}[i%3], []string{"info", "warn", "error"}[i%3],
			msg, "h1", at, randomText(r, size))
	}
	path := filepath.Join(dir, "sealed", "segment-202605121000.parquet")
	s0Exec(t, db, fmt.Sprintf(`COPY (SELECT %s FROM ev) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3, ROW_GROUP_SIZE_BYTES '8MB')`, s0Cols, path))
	s0Register(t, cat, "202605121000", path, s0Hour, s0Hour.Add(time.Hour-time.Microsecond), int64(rows))
	if err := os.WriteFile(filepath.Join(dir, "done"), []byte(stamp), 0o644); err != nil {
		t.Fatal(err)
	}
}

// m173Kept reports whether dir holds a finished fixture of shape to
// measure: one whose done file holds its stamp, or with LP173_REUSE set
// any finished one, without reading the generator (a tree that predates
// it may not have it). Otherwise it removes dir and returns the stamp
// for the caller to write the fixture again.
func m173Kept(t *testing.T, dir, shape string) (string, bool) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(dir, "done"))
	if os.Getenv("LP173_REUSE") != "" && os.Getenv("LP173_REGENERATE") != "" {
		t.Fatal("LP173_REUSE and LP173_REGENERATE are both set; set one")
	}
	if os.Getenv("LP173_REUSE") != "" {
		if err != nil {
			t.Fatalf("LP173_REUSE is set but %s has no finished fixture: %v", dir, err)
		}
		t.Logf("M173 fixture %s reused as it is", filepath.Base(dir))
		return "", true
	}
	stamp := m173Stamp(t, shape)
	if err == nil && string(got) == stamp && os.Getenv("LP173_REGENERATE") == "" {
		t.Logf("M173 fixture %s reused (%.12s)", filepath.Base(dir), stamp)
		return stamp, true
	}
	why := "missing"
	switch {
	case os.Getenv("LP173_REGENERATE") != "":
		why = "LP173_REGENERATE"
	case err == nil:
		why = "generator or shape changed"
	}
	t.Logf("M173 fixture %s written (%s, %.12s)", filepath.Base(dir), why, stamp)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	return stamp, false
}

// m173GenDecls are the declarations in this package that decide a
// fixture's bytes, and m173GenPackages the packages (relative to this
// one) whose non-test files the generator writes through; a change to
// any of them changes every fixture's stamp.
var (
	m173GenDecls    = []string{"randomText", "s0Cols", "s0Exec", "s0Hour", "s0Large", "s0Register", "s0SmallW"}
	m173GenPackages = []string{"../catalog", "../storage/duckdb"}
)

var (
	m173GenOnce sync.Once
	m173Gen     string
	m173GenWarn string
	m173GenErr  error
)

// m173Stamp is the fingerprint of a fixture of shape: the source of
// m173GenDecls, read from the package's files, the non-test source of
// m173GenPackages, the DuckDB modules the test binary was built with,
// and the shape.
func m173Stamp(t *testing.T, shape string) string {
	t.Helper()
	m173GenOnce.Do(func() {
		m173Gen, m173GenWarn, m173GenErr = m173Generator()
		if m173GenWarn != "" {
			t.Logf("M173 warning: %s", m173GenWarn)
		}
	})
	if m173GenErr != nil {
		t.Fatalf("fixture fingerprint: %v", m173GenErr)
	}
	sum := sha256.Sum256([]byte(m173Gen + "\nshape " + shape))
	return hex.EncodeToString(sum[:])
}

func m173Generator() (gen, warn string, err error) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		return "", "", err
	}
	src := map[string]string{}
	fset := token.NewFileSet()
	for _, name := range files {
		b, err := os.ReadFile(name)
		if err != nil {
			return "", "", err
		}
		f, err := goparser.ParseFile(fset, name, b, 0)
		if err != nil {
			return "", "", err
		}
		text := func(n ast.Node) string {
			return string(b[fset.Position(n.Pos()).Offset:fset.Position(n.End()).Offset])
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					src[d.Name.Name] = text(d)
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					if vs, ok := s.(*ast.ValueSpec); ok {
						for _, id := range vs.Names {
							src[id.Name] = text(vs)
						}
					}
				}
			}
		}
	}
	var sb strings.Builder
	for _, name := range m173GenDecls {
		s, ok := src[name]
		if !ok {
			return "", "", fmt.Errorf("%s not found in the package's files", name)
		}
		sb.WriteString(s + "\n")
	}
	// The catalog rows and the DuckDB connection the generator writes
	// through: every non-test file of those packages.
	for _, pkg := range m173GenPackages {
		files, err := filepath.Glob(filepath.Join(pkg, "*.go"))
		if err != nil {
			return "", "", err
		}
		sort.Strings(files)
		n := 0
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			b, err := os.ReadFile(name)
			if err != nil {
				return "", "", err
			}
			sb.WriteString("file " + filepath.ToSlash(name) + "\n")
			sb.Write(b)
			n++
		}
		if n == 0 {
			return "", "", fmt.Errorf("no source files in %s", pkg)
		}
	}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return sb.String(), "build info unavailable: the fingerprint leaves out the DuckDB version", nil
	}
	for _, m := range bi.Deps {
		if strings.Contains(m.Path, "duckdb") {
			sb.WriteString(m.Path + "@" + m.Version + "\n")
			if m.Replace != nil {
				sb.WriteString("=> " + m.Replace.Path + "@" + m.Replace.Version + "\n")
			}
		}
	}
	return sb.String(), "", nil
}

func m173OneLine(s string, n int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > n {
		s = s[:n]
	}
	return s
}

func m173LastLines(s string, n int) string {
	l := strings.Split(strings.TrimSpace(s), "\n")
	if len(l) > n {
		l = l[len(l)-n:]
	}
	return strings.Join(l, " | ")
}
