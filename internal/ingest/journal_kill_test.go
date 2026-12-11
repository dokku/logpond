package ingest

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The kill tests run the test binary again as a child that works on a
// journal and stops at a hook: it tells the parent over its stdout and
// blocks there until the parent sends SIGKILL. The parent then checks
// what the next start finds.

const killEnv = "LOGPOND_JOURNAL_KILL_CHILD"

// fileStore "stores" events by appending their messages to a file and
// fsyncing it, so what was stored survives the kill.
type fileStore struct{ path string }

func (s fileStore) flush(_ context.Context, batch []Event) ([]Event, error) {
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return batch, err
	}
	defer f.Close()
	var b strings.Builder
	for _, ev := range batch {
		b.WriteString(ev.Message + "\n")
	}
	if _, err := f.WriteString(b.String()); err != nil {
		return batch, err
	}
	return nil, f.Sync()
}

func readStored(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(data))
}

func ready() {
	fmt.Println("READY")
	select {}
}

// TestJournalKillChild is the child; it does nothing unless run by a
// kill test.
func TestJournalKillChild(t *testing.T) {
	spec := os.Getenv(killEnv)
	if spec == "" {
		t.Skip("run by the kill tests")
	}
	mode, dir, _ := strings.Cut(spec, ":")
	jdir := filepath.Join(dir, "ingest-journal")
	store := fileStore{filepath.Join(dir, "stored.log")}
	switch mode {
	case "append":
		j, _ := OpenJournal(JournalOptions{Dir: jdir, RingBufferBytes: 8 << 20})
		j.hooks.afterRecord = func(n int) {
			if n == 25 {
				ready()
			}
		}
		_, _ = j.Append(evs("e", 60, 50<<10))
	case "append-random":
		j, _ := OpenJournal(JournalOptions{Dir: jdir, RingBufferBytes: 8 << 20})
		fmt.Println("READY")
		j.hooks.afterRecord = func(int) { time.Sleep(200 * time.Microsecond) }
		_, _ = j.Append(evs("e", 400, 10<<10))
		select {}
	case "replay":
		j, _ := OpenJournal(JournalOptions{Dir: jdir, RingBufferBytes: 8 << 20})
		calls := 0
		j.hooks.beforeStored = func() {
			calls++
			if calls == 2 {
				ready()
			}
		}
		replayChild(j, store)
	case "segdelete":
		j, _ := OpenJournal(JournalOptions{Dir: jdir, RingBufferBytes: 8 << 20})
		j.hooks.afterSegDelete = ready
		replayChild(j, store)
	case "remove":
		j, _ := OpenJournal(JournalOptions{Dir: jdir, RingBufferBytes: 8 << 20})
		j.hooks.betweenRemove = ready
		replayChild(j, store)
	case "ledgerswap":
		ledgerRewriteBytes = 1
		j, _ := OpenJournal(JournalOptions{Dir: jdir, RingBufferBytes: 8 << 20})
		_ = j
		j.hooks.beforeLedgerSwap = ready
		j.rewriteLedger()
	}
	select {}
}

func replayChild(j *Journal, store fileStore) {
	b := NewBuffer(8 << 20)
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetJournal(j)
	f.Run(context.Background())
}

// runChild starts the child in mode on dir and kills it at READY (or,
// with delay > 0, that long after READY).
func runChild(t *testing.T, mode, dir string, delay time.Duration) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestJournalKillChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), killEnv+"="+mode+":"+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = nil
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := make(chan string)
	go func() {
		s := bufio.NewScanner(out)
		for s.Scan() {
			lines <- s.Text()
		}
		close(lines)
	}()
	deadline := time.After(30 * time.Second)
	for got := false; !got; {
		select {
		case l, ok := <-lines:
			if !ok {
				_ = cmd.Wait()
				t.Fatalf("child %s exited before READY", mode)
			}
			got = l == "READY"
		case <-deadline:
			_ = cmd.Process.Kill()
			t.Fatalf("child %s never reached its hook", mode)
		}
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	go func() {
		for range lines {
		}
	}()
}

func seed(t *testing.T, dir string, events []Event) {
	t.Helper()
	j, err := OpenJournal(JournalOptions{Dir: filepath.Join(dir, "ingest-journal"), RingBufferBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	appendJ(t, j, events)
	_ = j.Close()
}

// finishReplay replays what the next start finds into the same stored
// log, and returns the log and the in-doubt count.
func finishReplay(t *testing.T, dir string) ([]string, int) {
	t.Helper()
	obs := &countObs{}
	j, err := OpenJournal(JournalOptions{Dir: filepath.Join(dir, "ingest-journal"), RingBufferBytes: 8 << 20, Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	store := fileStore{filepath.Join(dir, "stored.log")}
	b := NewBuffer(8 << 20)
	f := NewFlusher(b, time.Millisecond, 0, store.flush, nil)
	f.SetJournal(j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	waitFor(t, "the replay", func() bool { return j.Pending() == 0 })
	cancel()
	<-done
	return readStored(t, store.path), obs.inDoubt
}

func countEach(got []string) map[string]int {
	m := map[string]int{}
	for _, g := range got {
		m[g]++
	}
	return m
}

func TestJournalKill_DuringAppend(t *testing.T) {
	dir := t.TempDir()
	runChild(t, "append", dir, 0)
	got, _ := finishReplay(t, dir)
	if len(got) < 25 {
		t.Fatalf("only %d events survived a kill after record 25", len(got))
	}
	for i, m := range got {
		if m != fmt.Sprintf("e-%d", i) {
			t.Fatalf("replayed %v, not an in-order prefix", got)
		}
	}
}

func TestJournalKill_RandomTimesDuringAppend(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	for run := 0; run < 20; run++ {
		dir := t.TempDir()
		runChild(t, "append-random", dir, time.Duration(rand.IntN(60))*time.Millisecond)
		got, _ := finishReplay(t, dir)
		for i, m := range got {
			if m != fmt.Sprintf("e-%d", i) {
				t.Fatalf("run %d: replayed %v, not an in-order prefix", run, got)
			}
		}
	}
}

// TestJournalKill_AfterCommitBeforeStored kills a replay between a
// store and its STORED record: only that attempt's events are in doubt
// and may be stored twice; everything else is stored once.
func TestJournalKill_AfterCommitBeforeStored(t *testing.T) {
	dir := t.TempDir()
	events := evs("e", 40, 100<<10) // several chunks
	seed(t, dir, events)
	runChild(t, "replay", dir, 0)
	before := readStored(t, filepath.Join(dir, "stored.log"))
	got, inDoubt := finishReplay(t, dir)
	if inDoubt == 0 {
		t.Fatal("no events reported in doubt after a kill before STORED")
	}
	seen := countEach(got)
	twice := 0
	for _, m := range messages(events) {
		switch seen[m] {
		case 1:
		case 2:
			twice++
		default:
			t.Fatalf("%s stored %d times", m, seen[m])
		}
	}
	if twice != inDoubt {
		t.Fatalf("%d events stored twice, %d reported in doubt", twice, inDoubt)
	}
	if len(before) == 0 {
		t.Fatal("the child stored nothing before the kill")
	}
}

func TestJournalKill_AfterSegmentDelete(t *testing.T) {
	dir := t.TempDir()
	events := evs("e", 40, 100<<10)
	seed(t, dir, events)
	runChild(t, "segdelete", dir, 0)
	got, _ := finishReplay(t, dir)
	assertOnce(t, got, messages(events))
}

func TestJournalKill_BetweenSegmentsAndLedgerRemoval(t *testing.T) {
	dir := t.TempDir()
	events := evs("e", 5, 0)
	seed(t, dir, events)
	runChild(t, "remove", dir, 0)
	got, _ := finishReplay(t, dir)
	assertOnce(t, got, messages(events))
	if _, err := os.Stat(filepath.Join(dir, "ingest-journal", ledgerName)); !os.IsNotExist(err) {
		t.Fatalf("stale ledger left: %v", err)
	}
}

func TestJournalKill_DuringLedgerRewrite(t *testing.T) {
	dir := t.TempDir()
	events := evs("e", 6, 0)
	seed(t, dir, events)
	jdir := filepath.Join(dir, "ingest-journal")
	j := openJ(t, jdir)
	c, _ := j.loadChunk()
	storeSome(t, j, c, func(ev Event) bool { return ev.journalSeq <= 3 })
	_ = j.Close()
	runChild(t, "ledgerswap", dir, 0)
	store := &recStore{}
	replayAll(t, jdir, store)
	assertOnce(t, store.got(), []string{"e-3", "e-4", "e-5"})
}
