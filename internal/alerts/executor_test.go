package alerts

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// realFixture is a catalog, a segment manager and an executor with a
// pinned clock, as in internal/query's tests.
func realFixture(t testing.TB, now time.Time) (*catalog.Catalog, *segments.Manager, *query.Executor) {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Open(context.Background(), filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second,
		MemoryLimit: "128MB", Catalog: cat, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return cat, mgr, query.NewExecutor(cat, mgr, nil)
}

func flushEvents(t testing.TB, mgr *segments.Manager, now time.Time, n int) {
	t.Helper()
	services := []string{"web", "api", "worker", "billing"}
	levels := []string{"info", "info", "warn", "error"}
	batch := make([]ingest.Event, 0, 1000)
	for i := 0; i < n; i++ {
		ts := now.Add(-time.Duration(i%3000) * time.Second)
		batch = append(batch, ingest.Event{Timestamp: ts, Service: services[i%4], Level: levels[(i/4)%4],
			Message: fmt.Sprintf("request %d done", i), Source: "default", Host: "app-1",
			Attributes: map[string]any{"http": map[string]any{"status_code": 200 + (i%5)*100}},
			Rest:       `{}`})
		if len(batch) == cap(batch) {
			if err := mgr.Flush(context.Background(), batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := mgr.Flush(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
	}
}

// TestEvaluator_RealCountPath checks an alert against the real
// executor: the saved query's q is parsed and counted over the window.
func TestEvaluator_RealCountPath(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 30, 0, 0, time.UTC)
	cat, mgr, exec := realFixture(t, now)
	flushEvents(t, mgr, now, 400)
	ctx := context.Background()
	_ = cat.InsertSavedQuery(ctx, catalog.SavedQuery{ID: "sq-w", Name: "worker errors", QueryJSON: `{"q":"service:worker level:error"}`})
	if err := cat.UpsertAlert(ctx, catalog.AlertRule{SavedQueryID: "sq-w", Enabled: true, Comparator: "above",
		Threshold: 5, Window: "1h", Delivery: DeliveryWebhook, Target: "http://127.0.0.1:1/"}, now); err != nil {
		t.Fatal(err)
	}
	e := New(Options{Catalog: cat, Counter: exec, MaxTimeRange: 7 * 24 * time.Hour, WebhookTimeout: 100 * time.Millisecond,
		RetryBackoff: time.Millisecond, Now: func() time.Time { return now }, Logger: discardLogger()})
	if err := e.CheckAll(ctx); err != nil {
		t.Fatal(err)
	}
	a, _ := cat.GetAlert(ctx, "sq-w")
	// Every 4th event is worker; levels cycle every 4 events per block of 16.
	want := int64(0)
	for i := 0; i < 400; i++ {
		if i%4 == 2 && (i/4)%4 == 3 {
			want++
		}
	}
	if a.LastError != "" || a.LastCount.Int64 != want || a.State != catalog.AlertStateTriggered {
		t.Fatalf("alert = count %d (want %d), state %s, err %q", a.LastCount.Int64, want, a.State, a.LastError)
	}
}

// TestEvaluator_MemoryWithManyAlerts measures check cycles with many
// alerts against the real executor. It is a measurement, not a gate:
// run it with LOGPOND_ALERT_MEMTEST=1 (optionally LOGPOND_ALERT_MEMTEST_ALERTS
// and LOGPOND_ALERT_MEMTEST_EVENTS).
func TestEvaluator_MemoryWithManyAlerts(t *testing.T) {
	if os.Getenv("LOGPOND_ALERT_MEMTEST") == "" {
		t.Skip("set LOGPOND_ALERT_MEMTEST=1 to measure")
	}
	alertsN := envInt("LOGPOND_ALERT_MEMTEST_ALERTS", 200)
	eventsN := envInt("LOGPOND_ALERT_MEMTEST_EVENTS", 200000)
	cycles := envInt("LOGPOND_ALERT_MEMTEST_CYCLES", 5)
	now := time.Date(2026, 12, 8, 10, 50, 0, 0, time.UTC)
	cat, mgr, exec := realFixture(t, now)
	flushEvents(t, mgr, now, eventsN)
	ctx := context.Background()
	queries := []string{"level:error", "service:worker level:error", "service:api @http.status_code:500",
		"-service:web", "level:(warn OR error)", `"request 1"`, "service:billing", "*"}
	windows := []string{"1m", "5m", "15m", "1h"}
	for i := 0; i < alertsN; i++ {
		id := fmt.Sprintf("sq-%04d", i)
		q := queries[i%len(queries)]
		if q == "*" {
			q = ""
		}
		_ = cat.InsertSavedQuery(ctx, catalog.SavedQuery{ID: id, Name: id, QueryJSON: fmt.Sprintf(`{"q":%q}`, q)})
		if err := cat.UpsertAlert(ctx, catalog.AlertRule{SavedQueryID: id, Enabled: true, Comparator: "above",
			Threshold: int64(i * 50), Window: windows[i%len(windows)], Delivery: DeliveryWebhook, Target: "http://127.0.0.1:1/"}, now); err != nil {
			t.Fatal(err)
		}
	}
	e := New(Options{Catalog: cat, Counter: exec, MaxTimeRange: 7 * 24 * time.Hour, WebhookTimeout: 50 * time.Millisecond,
		RetryBackoff: time.Millisecond, Now: func() time.Time { return now }, Logger: discardLogger()})

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	rssBase := maxRSS()

	var peakHeap uint64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var ms runtime.MemStats
		tk := time.NewTicker(5 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
				runtime.ReadMemStats(&ms)
				if ms.HeapInuse > peakHeap {
					peakHeap = ms.HeapInuse
				}
			}
		}
	}()
	var durations []time.Duration
	for c := 0; c < cycles; c++ {
		start := time.Now()
		if err := e.CheckAll(ctx); err != nil {
			t.Fatal(err)
		}
		durations = append(durations, time.Since(start))
	}
	close(stop)
	wg.Wait()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	list, _ := cat.ListAlerts(ctx, true)
	errs := 0
	for _, a := range list {
		if a.LastError != "" {
			errs++
		}
	}
	t.Logf("alerts=%d events=%d cycles=%d max_concurrent=%d", alertsN, eventsN, cycles, DefaultMaxConcurrent)
	t.Logf("cycle durations: %v", durations)
	t.Logf("go heap in use: before=%.1fMB peak=%.1fMB (+%.1fMB)", mb(base.HeapInuse), mb(peakHeap), mb(peakHeap)-mb(base.HeapInuse))
	t.Logf("go alloc per cycle: %.1fMB", mb(after.TotalAlloc-base.TotalAlloc)/float64(cycles))
	t.Logf("process max RSS: before checks=%.1fMB after=%.1fMB", rssBase, maxRSS())
	t.Logf("checks with errors: %d", errs)
}

func envInt(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil && n > 0 {
		return n
	}
	return def
}

func mb(b uint64) float64 { return float64(b) / (1 << 20) }

// maxRSS is the process's peak resident set in MB (ru_maxrss is bytes
// on macOS and KB on Linux).
func maxRSS() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	if runtime.GOOS == "darwin" {
		return float64(ru.Maxrss) / (1 << 20)
	}
	return float64(ru.Maxrss) / 1024
}

// An alert whose saved filter compares timestamp with something that is
// not a time records a clear error and keeps its state (#406).
func TestEvaluator_BadTimestampFilter(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 30, 0, 0, time.UTC)
	cat, mgr, exec := realFixture(t, now)
	flushEvents(t, mgr, now, 4)
	ctx := context.Background()
	for id, v := range map[string]string{"sq-junk": `"junk"`, "sq-nul": `"2026-12-08\u0000"`} {
		if err := cat.InsertSavedQuery(ctx, catalog.SavedQuery{ID: id, Name: id,
			QueryJSON: `{"filter":{"field":"timestamp","op":"gt","value":` + v + `}}`}); err != nil {
			t.Fatal(err)
		}
		if err := cat.UpsertAlert(ctx, catalog.AlertRule{SavedQueryID: id, Enabled: true, Comparator: "above",
			Threshold: 1, Window: "1h", Delivery: DeliveryWebhook, Target: "http://127.0.0.1:1/"}, now); err != nil {
			t.Fatal(err)
		}
	}
	e := New(Options{Catalog: cat, Counter: exec, MaxTimeRange: 7 * 24 * time.Hour, WebhookTimeout: 100 * time.Millisecond,
		RetryBackoff: time.Millisecond, Now: func() time.Time { return now }, Logger: discardLogger()})
	if err := e.CheckAll(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"sq-junk", "sq-nul"} {
		a, err := cat.GetAlert(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(a.LastError, "is not a time") || strings.Contains(a.LastError, "SELECT") || a.State == catalog.AlertStateTriggered {
			t.Errorf("%s: state %s, error %q", id, a.State, a.LastError)
		}
	}
}
