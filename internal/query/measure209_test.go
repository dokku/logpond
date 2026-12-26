//go:build measure209

package query_test

// The sealing-reads measurement harness (#209): one closed hour of
// random-filler events seals beside live ingest while query clients
// read the sealing hour back to back, in three arms (0, 1 and 3
// clients); duty is the share of the seal a reader statement ran. It is behind the measure209 build tag, so
// `go test ./...` and CI skip it; check it compiles with
// `go vet -tags measure209 ./internal/query`. Run in a container with
// the reference host's limits:
//
//	docker run --rm --cpus 1 --memory 2g -v "$PWD":/src -w /src golang:1.26-bookworm \
//	  go test -tags measure209 ./internal/query -run '^TestMeasure209$' -v -timeout 90m
//
// LP209_SIZES picks the event sizes (default "1024,2048") and LP209_ROWS
// the rows of the sealing hour (default 150000), the same in every arm.
// Each line it logs starts with M209.

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

const m209Hour = "202605121300"

// m209Gate is the executor's sealing gate, timing each grant: the time
// from a grant to its release is a statement's run on the reader.
type m209Gate struct {
	e        *query.Executor
	mu       sync.Mutex
	spans    [][2]time.Time
	grants   int
	maxBytes int64
}

// busyWithin is how long reader statements ran inside [from, to].
func (g *m209Gate) busyWithin(from, to time.Time) time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	var d time.Duration
	for _, s := range g.spans {
		a, b := s[0], s[1]
		if a.Before(from) {
			a = from
		}
		if b.After(to) {
			b = to
		}
		if b.After(a) {
			d += b.Sub(a)
		}
	}
	return d
}

func (g *m209Gate) Acquire(ctx context.Context, b int64, t int) (segments.SealingGrant, error) {
	x, err := g.e.AcquireSealing(ctx, b, t)
	if err != nil {
		return segments.SealingGrant{}, err
	}
	start := time.Now()
	rel := x.Release
	x.Release = func() {
		g.mu.Lock()
		g.spans = append(g.spans, [2]time.Time{start, time.Now()})
		g.grants++
		g.maxBytes = max(g.maxBytes, x.Bytes)
		g.mu.Unlock()
		rel()
	}
	return segments.SealingGrant(x), nil
}

func (g *m209Gate) AcquireReplay(ctx context.Context, b, h int64) (segments.SealingGrant, bool) {
	x, ok := g.e.AcquireSealingReplay(ctx, b, h)
	return segments.SealingGrant(x), ok
}

func (g *m209Gate) ReserveSpill(n int64) func() { return g.e.ReserveSealingSpill(n) }

// m209Logs counts the seal's out-of-memory retries.
type m209Logs struct {
	slog.Handler
	oomRetries *atomic.Int64
}

func (h m209Logs) Handle(ctx context.Context, r slog.Record) error {
	if strings.Contains(r.Message, "retrying at the configured limit") {
		h.oomRetries.Add(1)
	}
	return h.Handler.Handle(ctx, r)
}

func (h m209Logs) WithAttrs(a []slog.Attr) slog.Handler {
	return m209Logs{Handler: h.Handler.WithAttrs(a), oomRetries: h.oomRetries}
}

func rssKiB() int64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "VmRSS:"); ok {
			n, _ := strconv.ParseInt(strings.Fields(v)[0], 10, 64)
			return n
		}
	}
	return 0
}

func TestMeasure209(t *testing.T) {
	sizes := []int64{1024, 2048}
	if v := os.Getenv("LP209_SIZES"); v != "" {
		sizes = nil
		for _, s := range strings.Split(v, ",") {
			n, _ := strconv.ParseInt(s, 10, 64)
			sizes = append(sizes, n)
		}
	}
	rows := 150000
	if v := os.Getenv("LP209_ROWS"); v != "" {
		rows, _ = strconv.Atoi(v)
	}
	for _, size := range sizes {
		for _, arm := range []int{0, 1, 3} {
			t.Run(fmt.Sprintf("size=%d/load=%d", size, arm), func(t *testing.T) { m209Run(t, size, rows, arm) })
		}
	}
}

func m209Run(t *testing.T, size int64, rows, load int) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	var oom atomic.Int64
	logger := slog.New(m209Logs{Handler: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}), oomRetries: &oom})
	var clockMu sync.Mutex
	clock := time.Date(2026, 5, 12, 13, 5, 0, 0, time.UTC)
	now := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return clock }
	lread := limits.DeriveSealedReads(size)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second,
		MemoryLimit: "128MB", SealMemoryLimit: "64MB",
		EventSize: size, MaxThreads: 1, SealThreads: 1, SealingReadThreads: 1,
		SealedReadLimit: lread, Catalog: cat, Logger: logger, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	rng := rand.New(rand.NewSource(1))
	const alpha = "abcdefghijklmnopqrstuvwxyz0123456789 "
	filler := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alpha[rng.Intn(len(alpha))]
		}
		return string(b)
	}
	write := func(base time.Time, n int, step time.Duration) {
		const batch = 2000
		for i := 0; i < n; i += batch {
			evs := make([]ingest.Event, 0, batch)
			for j := i; j < min(i+batch, n); j++ {
				evs = append(evs, ingest.Event{
					Timestamp: base.Add(time.Duration(j) * step), Source: "default",
					Level:   []string{"info", "warn", "error"}[j%3],
					Service: fmt.Sprintf("svc-%d", j%7), Message: filler(int(size) / 4),
					Attributes: map[string]any{"user": j % 100}, Rest: filler(int(size) / 2),
				})
			}
			if err := mgr.Flush(ctx, evs); err != nil {
				t.Fatal(err)
			}
		}
	}
	hourStart := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	write(hourStart, rows, time.Hour/time.Duration(rows))
	clockMu.Lock()
	clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	clockMu.Unlock()

	exec := query.NewExecutor(cat, mgr, logger)
	defer exec.Close()
	if err := exec.SetSealedReads(query.SealedReadOptions{Limit: lread, EventSize: size, MaxThreads: 1,
		Floor: limits.SealedReadFloor, TempDir: filepath.Join(dir, "query-tmp")}); err != nil {
		t.Fatal(err)
	}
	gate := &m209Gate{e: exec}
	mgr.SetSealingReads(gate)

	hourReq := query.Request{From: hourStart, To: hourStart.Add(time.Hour - time.Microsecond), MaxTimeRange: 24 * time.Hour}
	countHour := func() (int64, error) {
		h, err := exec.Histogram(ctx, hourReq)
		return h.Total, err
	}
	before, err := countHour()
	if err != nil || before != int64(rows) {
		t.Fatalf("count before the seal = %d, %v", before, err)
	}

	var readyAt, limitAt atomic.Int64
	sealStart := time.Now()
	segments.SetSealingTestHooks(mgr, segments.SealingTestHooks{
		SealLimitSet: func(string) { limitAt.Store(int64(time.Since(sealStart))) },
		SealReady:    func(string) { readyAt.Store(int64(time.Since(sealStart))) },
	})

	stop := make(chan struct{})
	var wg sync.WaitGroup
	// Live ingest into the current window, at 1,000 events a second.
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		i := 0
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			evs := make([]ingest.Event, 100)
			for j := range evs {
				evs[j] = ingest.Event{Timestamp: time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC).Add(time.Duration(i) * time.Millisecond),
					Source: "default", Message: "live", Rest: filler(int(size) - 100), Attributes: map[string]any{}}
				i++
			}
			_ = mgr.Flush(ctx, evs)
		}
	}()
	// Sampler: the seal instance's limit and memory, and RSS.
	var sealLimits, writerLimits sync.Map
	var sealMemPeak, rssPeak, readerMemPeak atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			if r := rssKiB(); r > rssPeak.Load() {
				rssPeak.Store(r)
			}
			if n, ok := segments.SealingReaderMemoryForTest(mgr, m209Hour); ok && n > readerMemPeak.Load() {
				readerMemPeak.Store(n)
			}
			// The seal sets its limit right after the freeze (the
			// SealLimitSet hook), before its checkpoint at freeze; before
			// that the writer runs at the limit it had, recorded apart.
			c := segments.SealingConnForTest(mgr, m209Hour)
			if c == nil || c.DB() == nil {
				continue
			}
			var lim string
			var mem int64
			if limitAt.Load() == 0 {
				if c.DB().QueryRowContext(ctx, "SELECT current_setting('memory_limit')").Scan(&lim) == nil {
					writerLimits.Store(lim, true)
				}
				continue
			}
			if c.DB().QueryRowContext(ctx, "SELECT current_setting('memory_limit')").Scan(&lim) == nil {
				sealLimits.Store(lim, true)
			}
			if c.DB().QueryRowContext(ctx, "SELECT coalesce(sum(memory_usage_bytes), 0) FROM duckdb_memory()").Scan(&mem) == nil && mem > sealMemPeak.Load() {
				sealMemPeak.Store(mem)
			}
		}
	}()
	// The query load on the sealing hour.
	var mismatches, busy, qerrs atomic.Int64
	var latMu sync.Mutex
	var lats []time.Duration
	timed := func(name string, fn func() error) {
		s := time.Now()
		err := fn()
		d := time.Since(s)
		latMu.Lock()
		lats = append(lats, d)
		latMu.Unlock()
		if err != nil {
			if errors209IsBusy(err) {
				busy.Add(1)
			} else {
				qerrs.Add(1)
				t.Logf("M209 query %s error: %v", name, err)
			}
		}
	}
	page := func() {
		req := hourReq
		req.Form, req.DisplayLimit, req.Limit = query.FormUI, 300, 50
		req.Facets = []query.FacetSpec{{Name: "service", Field: "service"}, {Name: "level", Field: "level"}}
		timed("search", func() error { _, err := exec.Run(ctx, req); return err })
		timed("histogram", func() error {
			n, err := countHour()
			if err == nil && n != int64(rows) {
				mismatches.Add(1)
				t.Logf("M209 histogram during the seal = %d, want %d", n, rows)
			}
			return err
		})
		timed("count", func() error { _, _, _, _, err := exec.Count(ctx, hourReq, 0); return err })
	}
	alert := func() {
		req := hourReq
		req.From = hourStart.Add(45 * time.Minute)
		req.Search = "level:error"
		timed("alert", func() error { _, _, _, _, err := exec.Count(ctx, req, 0); return err })
	}
	// Each client loops a page (search with facets, histogram, count)
	// and an alert count back to back from the moment reads go to the
	// reader: a seal here lasts seconds, so a 30s page cadence would
	// see none. Client 0 starts with an export of the hour.
	for c := 0; c < load; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			exported := c != 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				if readyAt.Load() == 0 {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				if !exported {
					exported = true
					req := hourReq
					req.Limit = 20000
					timed("export", func() error {
						x, err := exec.PrepareExport(ctx, req)
						if err != nil {
							return err
						}
						defer x.Close()
						_, err = x.Stream(ctx, query.StreamAll, func(query.ResultEvent) error { return nil })
						return err
					})
				}
				page()
				alert()
			}
		}(c)
	}
	diskBefore := m209Du(dir)
	var diskPeak atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(250 * time.Millisecond):
			}
			if d := m209Du(dir); d > diskPeak.Load() {
				diskPeak.Store(d)
			}
		}
	}()
	sealed, serr := mgr.SealOnce(ctx)
	sealEnd := time.Now()
	sealDur := sealEnd.Sub(sealStart)
	close(stop)
	wg.Wait()
	if serr != nil || len(sealed) != 1 {
		t.Fatalf("seal: %v %v", sealed, serr)
	}
	after, err := countHour()
	if err != nil || after != int64(rows) {
		t.Fatalf("count after the seal = %d, %v", after, err)
	}
	var limitsSeen, writerSeen []string
	sealLimits.Range(func(k, _ any) bool { limitsSeen = append(limitsSeen, k.(string)); return true })
	writerLimits.Range(func(k, _ any) bool { writerSeen = append(writerSeen, k.(string)); return true })
	var p50, p95, maxLat time.Duration
	if len(lats) > 0 {
		sortDurations(lats)
		p50, p95, maxLat = lats[len(lats)/2], lats[len(lats)*95/100], lats[len(lats)-1]
	}
	duty := float64(gate.busyWithin(sealStart, sealEnd)) / float64(sealDur)
	gate.mu.Lock()
	grants, maxBytes := gate.grants, gate.maxBytes
	gate.mu.Unlock()
	t.Logf("M209 size=%d rows=%d load=%d seal=%s limit_set=%s ready=%s oom_retries=%d writer_limits_before=%v seal_limits=%v seal_mem_peak_mib=%.1f reader_mem_peak_mib=%.1f rss_peak_mib=%.1f grants=%d max_grant_mib=%.1f duty=%.3f queries=%d p50=%s p95=%s max=%s busy=%d errors=%d mismatches=%d before=%d after=%d disk_before_mib=%.0f disk_peak_mib=%.0f",
		size, rows, load, sealDur.Round(time.Millisecond), time.Duration(limitAt.Load()).Round(time.Millisecond), time.Duration(readyAt.Load()).Round(time.Millisecond), oom.Load(), writerSeen, limitsSeen,
		float64(sealMemPeak.Load())/(1<<20), float64(readerMemPeak.Load())/(1<<20), float64(rssPeak.Load())/1024, grants, float64(maxBytes)/(1<<20), duty,
		len(lats), p50.Round(time.Millisecond), p95.Round(time.Millisecond), maxLat.Round(time.Millisecond), busy.Load(), qerrs.Load(), mismatches.Load(), before, after, float64(diskBefore)/(1<<20), float64(diskPeak.Load())/(1<<20))
	if oom.Load() > 0 || len(limitsSeen) > 1 || mismatches.Load() > 0 || qerrs.Load() > 0 || readerMemPeak.Load() > maxBytes+16<<20 {
		t.Errorf("M209 gate failed")
	}
}

func errors209IsBusy(err error) bool {
	return err != nil && strings.Contains(err.Error(), "sealed_reads_busy")
}

func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}

// m209Du is the bytes under dir.
func m209Du(dir string) int64 {
	var n int64
	_ = filepath.Walk(dir, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			n += fi.Size()
		}
		return nil
	})
	return n
}
