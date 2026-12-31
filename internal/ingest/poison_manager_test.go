package ingest_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// #326 with a real segment manager: the classifier, the appender's
// error and the manager's wrapping all run.

type realHarness struct {
	t     *testing.T
	dir   string
	clock time.Time
	cat   *catalog.Catalog
}

func newRealHarness(t *testing.T) *realHarness {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Open(context.Background(), filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	return &realHarness{t: t, dir: dir, clock: time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC), cat: cat}
}

func (h *realHarness) manager() *segments.Manager {
	h.t.Helper()
	mgr, err := segments.New(segments.Options{
		DataDir: h.dir, Window: time.Hour, SealGrace: time.Hour, MemoryLimit: "256MB",
		Catalog: h.cat, Now: func() time.Time { return h.clock }, Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := mgr.Recover(context.Background()); err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func (h *realHarness) raws(mgr *segments.Manager, id string) []string {
	h.t.Helper()
	rows, ok, err := mgr.QueryActive(context.Background(), id, "SELECT rest FROM events")
	if err != nil {
		h.t.Fatalf("query %s: %v", id, err)
	}
	if !ok {
		return nil
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			h.t.Fatal(err)
		}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func flushFunc(mgr *segments.Manager) ingest.FlushFunc {
	return func(ctx context.Context, batch []ingest.Event) ([]ingest.Event, error) {
		err := mgr.Flush(ctx, batch)
		if err == nil {
			return nil, nil
		}
		var fe *segments.FlushError
		if errors.As(err, &fe) {
			return fe.Unstored, err
		}
		return batch, err
	}
}

func ev(t time.Time, raw string) ingest.Event {
	return ingest.Event{Timestamp: t, Source: "web", Message: raw, Rest: raw}
}

// A journal holding a record a real segment refuses (a timestamp past
// year 294246, journalled with decodeEvent's repairs turned off) replays
// at start: the row goes to the dead-letter folder, the rest is stored,
// and later ingest is stored.
func TestReplay_RealSegmentRefusedRow(t *testing.T) {
	defer ingest.SetJournalRepairForTest(false)()
	h := newRealHarness(t)
	jdir := filepath.Join(h.dir, "ingest-journal")
	j, err := ingest.OpenJournal(ingest.JournalOptions{Dir: jdir, RingBufferBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	bad := ev(time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC), `{"bad":true}`)
	if dropped, err := j.Append([]ingest.Event{ev(h.clock, "a"), bad, ev(h.clock, "b")}); err != nil || len(dropped) > 0 {
		t.Fatalf("append: %v %d", err, len(dropped))
	}
	_ = j.Close()

	mgr := h.manager()
	j, err = ingest.OpenJournal(ingest.JournalOptions{Dir: jdir, RingBufferBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	buf := ingest.NewBuffer(64 << 20)
	f := ingest.NewFlusher(buf, 10*time.Millisecond, 0, flushFunc(mgr), slog.New(slog.DiscardHandler))
	dlDir := filepath.Join(h.dir, "ingest-deadletter")
	f.SetDeadLetter(ingest.OpenDeadLetter(ingest.DeadLetterOptions{Dir: dlDir}))
	reasons := map[string]int{}
	f.OnDeadLetter(func(r string, n int) { reasons[r] += n })
	f.SetJournal(j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	if err := buf.Append([]ingest.Event{ev(h.clock, "later")}); err != nil {
		t.Fatal(err)
	}
	id := mgr.SegmentID(h.clock)
	deadline := time.Now().Add(time.Minute)
	for len(h.raws(mgr, id)) < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if got := strings.Join(h.raws(mgr, id), ","); got != "a,b,later" {
		t.Fatalf("stored %s, want a,b,later", got)
	}
	if reasons["conversion"] != 1 {
		t.Fatalf("set aside %v", reasons)
	}
	files, _ := filepath.Glob(filepath.Join(dlDir, "*.ndjson"))
	if len(files) != 1 {
		t.Fatalf("dead-letter files %v", files)
	}
	data, _ := os.ReadFile(files[0])
	if !strings.Contains(string(data), `"raw":"{\"bad\":true}"`) || !strings.Contains(string(data), "300000-01-01") {
		t.Fatalf("dead letter %s", data)
	}
	if _, err := os.Stat(jdir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the journal is still there: %v", err)
	}
}

// A part spanning two segments, the second (by id) refusing a row:
// every good row is stored once, none twice.
func TestIsolate_RealTwoSegmentsNoDuplicates(t *testing.T) {
	h := newRealHarness(t)
	mgr := h.manager()
	// Open the previous hour's window too, so both are active.
	prev := h.clock.Add(-time.Hour)
	h.clock = prev
	if err := mgr.Flush(context.Background(), []ingest.Event{ev(prev, "p0")}); err != nil {
		t.Fatal(err)
	}
	h.clock = prev.Add(time.Hour)
	cur := h.clock
	buf := ingest.NewBuffer(64 << 20)
	f := ingest.NewFlusher(buf, 10*time.Millisecond, 0, flushFunc(mgr), slog.New(slog.DiscardHandler))
	f.SetDeadLetter(ingest.OpenDeadLetter(ingest.DeadLetterOptions{Dir: filepath.Join(h.dir, "ingest-deadletter")}))
	var batch []ingest.Event
	for i := range 20 {
		batch = append(batch, ev(prev.Add(time.Duration(i)*time.Second), "p"+string(rune('a'+i))))
		batch = append(batch, ev(cur.Add(time.Duration(i)*time.Second), "c"+string(rune('a'+i))))
	}
	// A refused row in the current (later id) window.
	bad := ingest.Event{Timestamp: cur, Source: "web", Rest: "bad\xff"}
	batch = append(batch[:31], append([]ingest.Event{bad}, batch[31:]...)...)
	if err := buf.Append(batch); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	deadline := time.Now().Add(time.Minute)
	for len(h.raws(mgr, mgr.SegmentID(cur))) < 20 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	prevRows := h.raws(mgr, mgr.SegmentID(prev))
	curRows := h.raws(mgr, mgr.SegmentID(cur))
	if len(prevRows) != 21 || len(curRows) != 20 {
		t.Fatalf("previous window %d rows (want 21), current %d (want 20)", len(prevRows), len(curRows))
	}
	seen := map[string]bool{}
	for _, r := range append(prevRows, curRows...) {
		if seen[r] {
			t.Fatalf("%s stored twice", r)
		}
		seen[r] = true
	}
}
