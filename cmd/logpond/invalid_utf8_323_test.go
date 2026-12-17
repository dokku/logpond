package main

import (
	"context"
	"log/slog"
	"path/filepath"
	"sort"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/segments"
)

// utf8Harness is a real segment manager in a temporary data dir, opened
// again by each run of a test that restarts Logpond.
type utf8Harness struct {
	t     *testing.T
	dir   string
	clock time.Time
	cat   *catalog.Catalog
}

func newUTF8Harness(t *testing.T) *utf8Harness {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Open(context.Background(), filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	return &utf8Harness{t: t, dir: dir, clock: time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC), cat: cat}
}

func (h *utf8Harness) manager(logger *slog.Logger) *segments.Manager {
	h.t.Helper()
	mgr, err := segments.New(segments.Options{
		DataDir: h.dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "256MB",
		Catalog: h.cat, Now: func() time.Time { return h.clock }, Logger: logger,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := mgr.Recover(context.Background()); err != nil {
		h.t.Fatal(err)
	}
	return mgr
}

func (h *utf8Harness) journalOptions(logger *slog.Logger) ingest.JournalOptions {
	return ingest.JournalOptions{Dir: filepath.Join(h.dir, "ingest-journal"), RingBufferBytes: 64 << 20, Logger: logger}
}

// storedRaw returns the raw column of every stored row, sorted.
func (h *utf8Harness) storedRaw(mgr *segments.Manager) []string {
	h.t.Helper()
	rows, ok, err := mgr.QueryActive(context.Background(), mgr.SegmentID(h.clock), "SELECT raw FROM events")
	if err != nil || !ok {
		h.t.Fatalf("query: ok=%v err=%v", ok, err)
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

// TestIngest_InvalidUTF8StoredWithItsBatch guards #323 end to end with a
// real segment: a batch holding lines with invalid UTF-8 in the raw text,
// the message, an attribute value and an attribute key is stored whole,
// and live tail and the segment hold the same text. Before the fix one
// such line failed the whole appender batch, which was then retried
// forever, holding back everything ingested after it.
func TestIngest_InvalidUTF8StoredWithItsBatch(t *testing.T) {
	h := newUTF8Harness(t)
	logger := slog.New(slog.DiscardHandler)
	mgr := h.manager(logger)
	t.Cleanup(func() { _ = mgr.Close() })
	ex := ingest.NewExtractor(ingest.SourceSpec{Name: "default", Extract: map[string][]string{"message": {"msg"}}})
	ex.Now = func() time.Time { return h.clock }
	var batch []ingest.Event
	for _, line := range []string{
		`{"msg":"good 1"}`,
		"{\"msg\":\"raw\"} \xff",
		"{\"msg\":\"bad \xfe message\"}",
		"{\"msg\":\"value\",\"k\":\"v\xc3\"}",
		"{\"msg\":\"key\",\"k\x80\":\"v\"}",
		`{"msg":"good 2"}`,
	} {
		ev, err := ex.Extract([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, ev)
	}

	buf := ingest.NewBuffer(64 << 20)
	fanout := ingest.NewFanout()
	tail := fanout.Subscribe(64)
	fl := newIngestFlusher(buf, mgr, fanout, metrics.New(metrics.Options{}), logger)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { fl.Run(ctx); close(done) }()
	if err := buf.Append(batch); err != nil {
		t.Fatal(err)
	}
	var tailRaw []string
	for range batch {
		select {
		case ev := <-tail.Events:
			tailRaw = append(tailRaw, ev.Raw)
		case <-time.After(2 * time.Minute):
			t.Fatalf("live tail got %d of %d events; the batch was not stored", len(tailRaw), len(batch))
		}
	}
	// A later batch is stored too: nothing is held behind the first.
	later, _ := ex.Extract([]byte(`{"msg":"later"}`))
	if err := buf.Append([]ingest.Event{later}); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-tail.Events:
		tailRaw = append(tailRaw, ev.Raw)
	case <-time.After(2 * time.Minute):
		t.Fatal("the later batch was not stored")
	}
	stop()
	<-done

	sort.Strings(tailRaw)
	stored := h.storedRaw(mgr)
	if len(stored) != len(tailRaw) {
		t.Fatalf("stored %d rows, live tail showed %d", len(stored), len(tailRaw))
	}
	for i := range stored {
		if stored[i] != tailRaw[i] {
			t.Errorf("stored raw %q, live tail showed %q", stored[i], tailRaw[i])
		}
		if !utf8.ValidString(stored[i]) {
			t.Errorf("stored raw %q is not valid UTF-8", stored[i])
		}
	}
}

// TestRestart_InvalidUTF8JournalRecovers reproduces a data dir stuck by
// #323 before the fix and checks that it recovers on upgrade with no
// manual step: a batch whose raw line holds invalid UTF-8 (as Extract
// kept it before) is refused by the segment, held, and journalled at the
// stop. At the next start the journal replays, the bad bytes become
// U+FFFD, the whole batch is stored, and ingest goes on.
func TestRestart_InvalidUTF8JournalRecovers(t *testing.T) {
	h := newUTF8Harness(t)
	const (
		heldMsg     = "storing events failed; holding them for a retry"
		replayedMsg = "stored every journalled event; removed the ingest journal"
	)
	ctx := context.Background()

	// First run, as before the fix: the batch fails, is held, and is
	// journalled at the stop.
	sig := newLogSignal(heldMsg)
	logger := slog.New(sig)
	mgr := h.manager(logger)
	j, err := ingest.OpenJournal(h.journalOptions(logger))
	if err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(64 << 20)
	fl := newIngestFlusher(buf, mgr, ingest.NewFanout(), metrics.New(metrics.Options{}), logger)
	fl.SetRetry(time.Hour, time.Hour)
	fl.SetJournal(j)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	old := []ingest.Event{
		{Timestamp: h.clock, Level: "info", Source: "default", Message: "good", Raw: `{"msg":"good"}`},
		{Timestamp: h.clock, Level: "info", Source: "default", Message: "bad �", Raw: "{\"msg\":\"bad \xff\"}"},
	}
	if err := buf.Append(old); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the bad batch held", sig.ch(heldMsg))
	stop()
	<-done
	if j.Pending() != 2 {
		t.Fatalf("journalled %d events at the stop, want 2", j.Pending())
	}
	_ = j.Close()
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}

	// Second run, with the fix: the journal replays and new events follow.
	sig = newLogSignal(replayedMsg)
	logger = slog.New(sig)
	mgr = h.manager(logger)
	t.Cleanup(func() { _ = mgr.Close() })
	j, err = ingest.OpenJournal(h.journalOptions(logger))
	if err != nil {
		t.Fatal(err)
	}
	buf = ingest.NewBuffer(64 << 20)
	fanout := ingest.NewFanout()
	tail := fanout.Subscribe(64)
	fl = newIngestFlusher(buf, mgr, fanout, metrics.New(metrics.Options{}), logger)
	fl.SetJournal(j)
	runCtx, stop = context.WithCancel(ctx)
	done = make(chan struct{})
	go func() { fl.Run(runCtx); close(done) }()
	waitFor(t, "the journal replayed", sig.ch(replayedMsg))
	after := ingest.Event{Timestamp: h.clock, Level: "info", Source: "default", Message: "after", Raw: `{"msg":"after"}`}
	if err := buf.Append([]ingest.Event{after}); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		waitFor(t, "every event stored", tail.Events)
	}
	stop()
	<-done

	want := []string{"{\"msg\":\"after\"}", "{\"msg\":\"bad �\"}", "{\"msg\":\"good\"}"}
	got := h.storedRaw(mgr)
	if len(got) != len(want) {
		t.Fatalf("stored %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("stored %q, want %q", got, want)
		}
	}
}
