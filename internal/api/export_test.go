package api

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// newExportServer flushes events into an active segment for the hour
// starting 2026-05-12T14:00Z and returns a server that can query them.
func newExportServer(t testing.TB, events []ingest.Event) *Server {
	t.Helper()
	srv, mgr, _ := newExportFixture(t)
	if err := mgr.Flush(context.Background(), events); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return srv
}

// newExportFixture returns a server over an empty segment manager whose
// clock starts at 2026-05-12T14:30Z, and a function that moves the clock.
func newExportFixture(t testing.TB) (*Server, *segments.Manager, func(time.Time)) {
	t.Helper()
	return newExportFixtureWith(t, nil)
}

// newExportFixtureWith is newExportFixture whose executor reads open
// segments through wrap(manager) when wrap is set.
func newExportFixtureWith(t testing.TB, wrap func(*segments.Manager) query.ActiveSegmentSource) (*Server, *segments.Manager, func(time.Time)) {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	var mu sync.Mutex
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      time.Hour,
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	var src query.ActiveSegmentSource = mgr
	if wrap != nil {
		src = wrap(mgr)
	}
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer:       buf,
		Metrics:      metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors:   map[string]*ingest.Extractor{},
		Executor:     query.NewExecutor(cat, src, nil),
		MaxTimeRange: 24 * time.Hour,
	})
	return srv, mgr, func(t time.Time) {
		mu.Lock()
		defer mu.Unlock()
		now = t
	}
}

func exportEventAt(i int, attrs map[string]any) ingest.Event {
	ts := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Millisecond)
	if attrs == nil {
		attrs = map[string]any{"i": i}
	}
	return ingest.Event{
		Timestamp:  ts,
		Service:    "api",
		Level:      "info",
		Message:    fmt.Sprintf("event %d", i),
		Host:       "app-1",
		Source:     "default",
		Attributes: attrs,
		Rest:       fmt.Sprintf(`{"message":"event %d"}`, i),
	}
}

func exportGet(t testing.TB, srv *Server, params url.Values) *httptest.ResponseRecorder {
	t.Helper()
	if !params.Has("from") {
		params.Set("from", "2026-05-12T14:00:00Z")
	}
	if !params.Has("to") {
		params.Set("to", "2026-05-12T15:00:00Z")
	}
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/query/export?"+params.Encode(), nil))
	return rr
}

func TestExport_NDJSON(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{
		exportEventAt(0, map[string]any{"user_id": 42, "http": map[string]any{"status": 500}}),
		exportEventAt(1, nil),
		exportEventAt(2, nil),
	})
	rr := exportGet(t, srv, url.Values{"format": {"ndjson"}, "q": {"-message:\"event 1\""}})
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	h := rr.Header()
	if got := h.Get("Content-Type"); got != "application/x-ndjson" {
		t.Errorf("Content-Type = %q", got)
	}
	if got := h.Get("Content-Disposition"); got != `attachment; filename="logpond-20260512T140000Z-20260512T150000Z.ndjson"` {
		t.Errorf("Content-Disposition = %q", got)
	}
	if h.Get(exportTruncatedHeader) != "false" || h.Get(exportRowCapHeader) != fmt.Sprint(query.ExportMaxRows) {
		t.Errorf("truncation headers = %q, %q", h.Get(exportTruncatedHeader), h.Get(exportRowCapHeader))
	}
	lines := strings.Split(strings.TrimSuffix(rr.Body.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %d, want 2:\n%s", len(lines), rr.Body)
	}
	// Newest first, like the search results.
	var ev map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &ev); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if ev["timestamp"] != "2026-05-12T14:00:00Z" || ev["message"] != "event 0" || ev["service"] != "api" || ev["raw"] != `{"message":"event 0"}` {
		t.Errorf("event = %v", ev)
	}
	attrs, _ := ev["attributes"].(map[string]any)
	if attrs["user_id"] != float64(42) || attrs["http"].(map[string]any)["status"] != float64(500) {
		t.Errorf("attributes = %v", attrs)
	}
	if !strings.Contains(lines[0], `"message":"event 2"`) {
		t.Errorf("first line = %s", lines[0])
	}
}

func TestExport_SortAsc(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, nil), exportEventAt(1, nil)})
	rr := exportGet(t, srv, url.Values{"sort": {"asc"}})
	if !strings.HasPrefix(rr.Body.String(), `{"timestamp":"2026-05-12T14:00:00Z"`) {
		t.Errorf("body = %s", rr.Body)
	}
}

func TestExport_CSV(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{
		exportEventAt(0, map[string]any{"user_id": 42, "http": map[string]any{"status": 500}, "tags": []any{"a", "b"}}),
		exportEventAt(1, map[string]any{"note": "has, comma and \"quotes\"\nand a newline", "big": int64(9007199254740993)}),
		exportEventAt(2, map[string]any{"cmd": "=HYPERLINK(\"x\")", "neg": -5, "ok": true, "none": nil}),
	})
	rr := exportGet(t, srv, url.Values{"format": {"csv"}, "sort": {"asc"}})
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	if got := rr.Header().Get("Content-Type"); got != "text/csv; charset=utf-8" {
		t.Errorf("Content-Type = %q", got)
	}
	if got := rr.Header().Get("Content-Disposition"); !strings.HasSuffix(got, `.csv"`) {
		t.Errorf("Content-Disposition = %q", got)
	}
	records, err := csv.NewReader(strings.NewReader(rr.Body.String())).ReadAll()
	if err != nil {
		t.Fatalf("parse csv: %v\n%s", err, rr.Body)
	}
	wantHeader := []string{"timestamp", "level", "service", "host", "source", "message",
		"attributes.big", "attributes.cmd", "attributes.http.status", "attributes.neg",
		"attributes.none", "attributes.note", "attributes.ok", "attributes.tags", "attributes.user_id"}
	if strings.Join(records[0], "|") != strings.Join(wantHeader, "|") {
		t.Fatalf("header = %v\nwant     %v", records[0], wantHeader)
	}
	if len(records) != 4 {
		t.Fatalf("records = %d, want 4", len(records))
	}
	col := func(row int, name string) string {
		for i, h := range records[0] {
			if h == name {
				return records[row][i]
			}
		}
		t.Fatalf("no column %s", name)
		return ""
	}
	checks := []struct {
		row        int
		name, want string
	}{
		{1, "timestamp", "2026-05-12T14:00:00Z"},
		{1, "message", "event 0"},
		{1, "attributes.http.status", "500"},
		{1, "attributes.tags", `["a","b"]`},
		{1, "attributes.user_id", "42"},
		{1, "attributes.note", ""},
		{2, "attributes.note", "has, comma and \"quotes\"\nand a newline"},
		{2, "attributes.big", "9007199254740993"},
		{3, "attributes.cmd", `'=HYPERLINK("x")`},
		{3, "attributes.neg", "-5"},
		{3, "attributes.ok", "true"},
		{3, "attributes.none", ""},
	}
	for _, c := range checks {
		if got := col(c.row, c.name); got != c.want {
			t.Errorf("row %d %s = %q, want %q", c.row, c.name, got, c.want)
		}
	}
	// The raw text with quotes and the newline must be quoted on the wire.
	if !strings.Contains(rr.Body.String(), "\"has, comma and \"\"quotes\"\"\nand a newline\"") {
		t.Errorf("CSV escaping missing in body:\n%s", rr.Body)
	}
}

// The CSV export's two passes read one snapshot (#217): rows written
// between them, with an attribute key the first pass never saw, are in
// neither, so the columns and the rows agree.
func TestExport_CSVPassesShareASnapshot(t *testing.T) {
	srv, mgr, _ := newExportFixture(t)
	ctx := context.Background()
	if err := mgr.Flush(ctx, []ingest.Event{exportEventAt(0, map[string]any{"k": 1}), exportEventAt(1, map[string]any{"k": 2})}); err != nil {
		t.Fatal(err)
	}
	afterCSVKeys = func() {
		if err := mgr.Flush(ctx, []ingest.Event{exportEventAt(2, map[string]any{"late_key": "x"})}); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { afterCSVKeys = nil })
	rr := exportGet(t, srv, url.Values{"format": {"csv"}, "sort": {"asc"}})
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	records, err := csv.NewReader(strings.NewReader(rr.Body.String())).ReadAll()
	if err != nil {
		t.Fatalf("parse csv: %v\n%s", err, rr.Body)
	}
	if got := strings.Join(records[0][6:], "|"); got != "attributes.k" {
		t.Errorf("attribute columns = %s, want attributes.k", got)
	}
	if len(records) != 3 {
		t.Errorf("records = %d, want the header and the 2 rows written before the export", len(records))
	}
}

func TestExport_StopsAtCap(t *testing.T) {
	events := make([]ingest.Event, query.ExportMaxRows+5)
	for i := range events {
		events[i] = exportEventAt(i, nil)
	}
	srv := newExportServer(t, events)
	for _, format := range []string{"ndjson", "csv"} {
		rr := exportGet(t, srv, url.Values{"format": {format}})
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: status %d", format, rr.Code)
		}
		if got := rr.Header().Get(exportTruncatedHeader); got != "true" {
			t.Errorf("%s: truncated = %q, want true", format, got)
		}
		lines := strings.Count(rr.Body.String(), "\n")
		want := query.ExportMaxRows
		if format == "csv" {
			want++ // header
		}
		if lines != want {
			t.Errorf("%s: lines = %d, want %d", format, lines, want)
		}
		// Newest first: the newest event leads, the oldest five are cut.
		if !strings.Contains(strings.SplitN(rr.Body.String(), "\n", 3)[map[string]int{"ndjson": 0, "csv": 1}[format]],
			fmt.Sprintf("event %d", len(events)-1)) {
			t.Errorf("%s: first row is not the newest event", format)
		}
	}

	// Exactly at the cap is not truncated.
	at := newExportServer(t, events[:query.ExportMaxRows])
	for _, format := range []string{"ndjson", "csv"} {
		rr := exportGet(t, at, url.Values{"format": {format}})
		if got := rr.Header().Get(exportTruncatedHeader); got != "false" {
			t.Errorf("%s at cap: truncated = %q, want false", format, got)
		}
	}
}

func TestExport_ErrorEnvelope(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, nil)})
	cases := []struct {
		name   string
		params url.Values
		status int
		code   string
	}{
		{"bad format", url.Values{"format": {"xml"}}, 400, "bad_request"},
		{"bad sort", url.Values{"sort": {"sideways"}}, 400, "bad_request"},
		{"missing from", url.Values{"from": {""}}, 400, "invalid_time_range"},
		{"bad to", url.Values{"to": {"yesterday"}}, 400, "invalid_time_range"},
		{"reversed range", url.Values{"from": {"2026-05-12T15:00:00Z"}, "to": {"2026-05-12T14:00:00Z"}}, 400, "invalid_time_range"},
		{"range too large", url.Values{"from": {"2026-05-01T00:00:00Z"}}, 400, "time_range_too_large"},
		{"bad query", url.Values{"q": {"service:"}}, 400, "invalid_query_syntax"},
		{"bad query csv", url.Values{"q": {"service:"}, "format": {"csv"}}, 400, "invalid_query_syntax"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rr := exportGet(t, srv, c.params)
			if rr.Code != c.status {
				t.Fatalf("status = %d, want %d (%s)", rr.Code, c.status, rr.Body)
			}
			var env errorEnvelope
			if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
				t.Fatalf("decode envelope: %v (%s)", err, rr.Body)
			}
			if env.Error.Code != c.code {
				t.Errorf("code = %q, want %q", env.Error.Code, c.code)
			}
			if rr.Header().Get("Content-Disposition") != "" {
				t.Errorf("error response has Content-Disposition")
			}
		})
	}

	t.Run("no executor", func(t *testing.T) {
		bare, _ := newTestServer(t, 1<<20)
		rr := exportGet(t, bare, url.Values{})
		if rr.Code != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", rr.Code)
		}
	})

	t.Run("wrong method", func(t *testing.T) {
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/query/export", nil))
		if rr.Code != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405", rr.Code)
		}
	})
}

// TestExport_MemoryBounded exports a capped result from a large
// dataset in sealed hourly segments through a real HTTP connection
// and checks the Go heap the export holds stays bounded while the body
// is several MiB. The bound is on the live heap (HeapAlloc after a
// forced GC), taken in the handler's goroutine at checkpoints where
// everything the export holds is still reachable: after the CSV's
// attributes pass and at each flush of the response, the last of which
// ends the stream. Garbage the GC has not yet freed depends on GC
// pacing, and so on other work on the host, and is not counted (#288);
// the peak heap in use is only checked against a loose backstop. With
// the default 16MB window a window holds the whole capped result, so
// the "small window" case sets a 1MB window, under which an export
// that buffers its rows fails. DuckDB's memory is outside the Go heap
// and is not checked: the process RSS (sampled with ps) is only
// logged. Set LOGPOND_EXPORT_MEM_ROWS to change the rows per hour
// (default 50,000 over four hours); skipped with -short.
func TestExport_MemoryBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("large dataset")
	}
	perHour := 50_000
	if v := os.Getenv("LOGPOND_EXPORT_MEM_ROWS"); v != "" {
		_, _ = fmt.Sscan(v, &perHour)
	}
	const hours = 4
	ctx := context.Background()
	srv, mgr, setNow := newExportFixture(t)
	pad := strings.Repeat("x", 300)
	start := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	for h := 0; h < hours; h++ {
		hour := start.Add(time.Duration(h) * time.Hour)
		setNow(hour.Add(30 * time.Minute))
		batch := make([]ingest.Event, 0, 5000)
		for i := 0; i < perHour; i++ {
			ev := exportEventAt(0, map[string]any{
				"user_id": i, "request_id": fmt.Sprintf("r-%d-%d", h, i), "path": "/api/v1/items/" + pad[:40],
				"http": map[string]any{"status": 200 + i%5, "method": "GET"},
			})
			ev.Timestamp = hour.Add(time.Duration(i) * (time.Hour / time.Duration(perHour)))
			ev.Message = fmt.Sprintf("request %d served %s", i, pad[:80])
			ev.Rest = fmt.Sprintf(`{"message":"request %d","pad":%q}`, i, pad)
			batch = append(batch, ev)
			if len(batch) == cap(batch) || i == perHour-1 {
				if err := mgr.Flush(ctx, batch); err != nil {
					t.Fatalf("flush: %v", err)
				}
				batch = batch[:0]
			}
		}
		setNow(hour.Add(time.Hour + 5*time.Minute))
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatalf("seal: %v", err)
		}
	}
	cp := &exportCheckpoints{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv.Handler().ServeHTTP(&exportCheckpointWriter{ResponseWriter: w, cp: cp}, r)
	}))
	defer ts.Close()
	afterCSVKeys = func() { cp.take("after the CSV attributes pass") }
	t.Cleanup(func() { afterCSVKeys = nil })

	const mib = 1 << 20
	cases := []struct {
		name string
		// window is the export's buffered window in bytes; 0 keeps the
		// default.
		window int64
		// limit bounds the live heap's growth. A sealed run is buffered
		// a window at a time under its read grant before it is written
		// (#173). At the default 16MB window that is the whole capped
		// result, about 10MiB live, so 24MiB allows a window over the
		// streamed export's few MiB. At a 1MB window the export holds
		// about 2MiB live (a window of rows and the write buffers), so
		// 5MiB leaves room for that while an export that buffers the
		// capped result (about 9MiB live) fails.
		limit int64
	}{
		{name: "default window", limit: 24 * mib},
		{name: "small window", window: 1 << 20, limit: 5 * mib},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.window > 0 {
				t.Cleanup(query.SetExportWindowForTest(256, c.window))
			}
			for _, format := range []string{"ndjson", "csv"} {
				runtime.GC()
				var base runtime.MemStats
				runtime.ReadMemStats(&base)
				baseRSS := exportCurrentRSS()
				cp.reset()

				var peakInuse, peakRSS atomic.Int64
				stop := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					var ms runtime.MemStats
					for {
						runtime.ReadMemStats(&ms)
						if v := int64(ms.HeapInuse); v > peakInuse.Load() {
							peakInuse.Store(v)
						}
						if v := exportCurrentRSS(); v > peakRSS.Load() {
							peakRSS.Store(v)
						}
						select {
						case <-stop:
							return
						case <-time.After(10 * time.Millisecond):
						}
					}
				}()

				began := time.Now()
				resp, err := http.Get(ts.URL + "/api/query/export?format=" + format +
					"&from=2026-05-12T10:00:00Z&to=2026-05-12T14:00:00Z")
				if err != nil {
					t.Fatalf("get: %v", err)
				}
				br := bufio.NewReaderSize(resp.Body, 4096)
				lines, bytesRead := 0, 0
				var readErr error
				for {
					line, err := br.ReadString('\n')
					bytesRead += len(line)
					if line != "" {
						lines++
					}
					if err != nil {
						readErr = err
						break
					}
				}
				_ = resp.Body.Close()
				close(stop)
				wg.Wait()

				if readErr != io.EOF {
					t.Errorf("%s: body ended with %v, want a clean EOF", format, readErr)
				}
				want := query.ExportMaxRows
				if format == "csv" {
					want++
				}
				if lines != want || resp.Header.Get(exportTruncatedHeader) != "true" {
					t.Errorf("%s: lines = %d (want %d), truncated = %q", format, lines, want, resp.Header.Get(exportTruncatedHeader))
				}
				peak, where, n := cp.result()
				if n == 0 {
					t.Fatalf("%s: no heap checkpoints were taken", format)
				}
				growth := int64(peak) - int64(base.HeapAlloc)
				inuseGrowth := peakInuse.Load() - int64(base.HeapInuse)
				t.Logf("%s: %d rows in %d sealed segments; %d lines, %.1f MiB body in %s; Go live heap %.1f MiB before, peak %.1f MiB (+%.1f MiB) %s, of %d checkpoints; heap in use +%.1f MiB at peak; RSS %.0f MiB before, peak %.0f MiB (+%.0f MiB)",
					format, perHour*hours, hours, lines, float64(bytesRead)/mib, time.Since(began).Round(time.Millisecond),
					float64(base.HeapAlloc)/mib, float64(peak)/mib, float64(growth)/mib, where, n,
					float64(inuseGrowth)/mib,
					float64(baseRSS)/mib, float64(peakRSS.Load())/mib, float64(peakRSS.Load()-baseRSS)/mib)
				// The body is several MiB; the live heap must not grow by
				// anything close to it.
				if growth > c.limit {
					t.Errorf("%s: live heap grew %d bytes during export (%s), want < %d", format, growth, where, c.limit)
				}
				// A buffer that grows and is freed between two
				// checkpoints is not in the live heap; the heap in use,
				// garbage included, still bounds a gross blow-up.
				if backstop := int64(64 * mib); inuseGrowth > backstop {
					t.Errorf("%s: heap in use grew %d bytes during export, want < %d", format, inuseGrowth, backstop)
				}
			}
		})
	}
}

// exportCheckpoints records the largest live heap an export's
// checkpoints saw and where.
type exportCheckpoints struct {
	mu      sync.Mutex
	n       int
	flushes int
	peak    uint64
	where   string
}

// take forces a GC and records the live heap (HeapAlloc) at where.
func (c *exportCheckpoints) take(where string) {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	if ms.HeapAlloc > c.peak {
		c.peak, c.where = ms.HeapAlloc, where
	}
}

// flushed takes the checkpoint of a flush, written bytes in.
func (c *exportCheckpoints) flushed(written int64) {
	c.mu.Lock()
	c.flushes++
	k := c.flushes
	c.mu.Unlock()
	c.take(fmt.Sprintf("at flush %d, %.1f MiB written", k, float64(written)/(1<<20)))
}

func (c *exportCheckpoints) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n, c.flushes, c.peak, c.where = 0, 0, 0, ""
}

func (c *exportCheckpoints) result() (uint64, string, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peak, c.where, c.n
}

// exportCheckpointWriter is a ResponseWriter that takes a heap
// checkpoint at each flush, in the handler's goroutine, before passing
// it on. Unwrap lets http.NewResponseController reach the connection's
// write deadline.
type exportCheckpointWriter struct {
	http.ResponseWriter
	cp      *exportCheckpoints
	written int64
}

func (w *exportCheckpointWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.written += int64(n)
	return n, err
}

func (w *exportCheckpointWriter) FlushError() error {
	w.cp.flushed(w.written)
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *exportCheckpointWriter) Flush() { _ = w.FlushError() }

func (w *exportCheckpointWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// exportCurrentRSS is the test process's resident set size in bytes,
// read with ps (0 when ps is unavailable).
func exportCurrentRSS() int64 {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0
	}
	kib, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0
	}
	return kib << 10
}
