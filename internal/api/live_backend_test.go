package api

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
)

// #207: jobs and handlers that make more than one backend call resolve
// the live backend once, so a reload that swaps it mid-job does not
// split the job across two backends.

// gate blocks the first call through it until release is closed.
type gate struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func newGate() *gate { return &gate{started: make(chan struct{}), release: make(chan struct{})} }

func (g *gate) pass() {
	first := false
	g.once.Do(func() { first = true })
	if first {
		close(g.started)
		<-g.release
	}
}

type gatedArchiver struct {
	*fakeBackend
	g *gate
}

func (b gatedArchiver) Archive(ctx context.Context, ref archive.SegmentRef) (archive.ArchiveResult, error) {
	b.g.pass()
	return b.fakeBackend.Archive(ctx, ref)
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestArchiveJob_KeepsBackendAcrossSwap(t *testing.T) {
	srv, cat, _ := newArchiveServer(t)
	first := gatedArchiver{fakeBackend: &fakeBackend{}, g: newGate()}
	second := &fakeBackend{}
	live := archive.NewLive(first)
	srv.archiveBackend = live
	dir := t.TempDir()
	insertSealedSegment(t, cat, "a", 72*time.Hour, dir)
	insertSealedSegment(t, cat, "b", 48*time.Hour, dir)

	if rr := postJSON(t, srv, "/api/archive", `{"older_than":"24h"}`); rr.Code != http.StatusAccepted {
		t.Fatalf("status %d: %s", rr.Code, rr.Body.String())
	}
	<-first.g.started
	live.Store(second)
	close(first.g.release)
	waitUntil(t, "both segments archived", func() bool { return len(first.archivedIDs()) == 2 })
	if got := second.archivedIDs(); len(got) != 0 {
		t.Fatalf("the swapped-in backend archived %v for a job started before the swap", got)
	}

	insertSealedSegment(t, cat, "c", 48*time.Hour, dir)
	if rr := postJSON(t, srv, "/api/archive", `{"segment_id":"c"}`); rr.Code != http.StatusAccepted {
		t.Fatalf("status %d: %s", rr.Code, rr.Body.String())
	}
	waitUntil(t, "the new job to use the new backend", func() bool { return len(second.archivedIDs()) == 1 })
}

type gatedRetriever struct {
	*retrieveBackend
	g     *gate
	mu    *sync.Mutex
	calls *[]string
}

func (b gatedRetriever) Retrieve(ctx context.Context, ref archive.SegmentRef, outDir string) (archive.RetrieveResult, error) {
	b.g.pass()
	b.mu.Lock()
	*b.calls = append(*b.calls, ref.ID)
	b.mu.Unlock()
	return b.retrieveBackend.Retrieve(ctx, ref, outDir)
}

func (b gatedRetriever) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(*b.calls)
}

func newGatedRetriever(inner *retrieveBackend) gatedRetriever {
	return gatedRetriever{retrieveBackend: inner, g: newGate(), mu: &sync.Mutex{}, calls: &[]string{}}
}

func TestRehydrateJob_KeepsBackendAcrossSwap(t *testing.T) {
	inner := newRetrieveBackend()
	first := newGatedRetriever(inner)
	second := newGatedRetriever(inner)
	close(second.g.release)
	live := archive.NewLive(first)
	srv, cat, _ := newRehydrateServer(t, live)

	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	registerArchivedSegment(t, cat, inner, "202604120000", start, start.Add(time.Hour), []byte("one"))
	registerArchivedSegment(t, cat, inner, "202604120100", start.Add(time.Hour), start.Add(2*time.Hour), []byte("two"))

	body := `{"time_range":{"from":"2026-04-12T00:00:00Z","to":"2026-04-13T00:00:00Z"}}`
	if rr := postJSON(t, srv, "/api/rehydrate", body); rr.Code != http.StatusAccepted {
		t.Fatalf("status %d: %s", rr.Code, rr.Body.String())
	}
	<-first.g.started
	live.Store(second)
	close(first.g.release)
	waitForState(t, cat, "202604120000", catalog.StateRehydrated)
	waitForState(t, cat, "202604120100", catalog.StateRehydrated)
	if first.count() != 2 || second.count() != 0 {
		t.Fatalf("retrieves: first %d, second %d; want 2 and 0", first.count(), second.count())
	}
}

// swappingVerifier swaps the live backend as soon as its capabilities
// are read, and records its Verify calls.
type swappingVerifier struct {
	*fakeBackend
	live     *archive.Live
	next     archive.Backend
	verified *bool
}

func (b swappingVerifier) Capabilities() archive.Capabilities {
	b.live.Store(b.next)
	return b.fakeBackend.Capabilities()
}

func (b swappingVerifier) Verify(ctx context.Context, ids []string) (archive.VerifyResult, error) {
	*b.verified = true
	return b.fakeBackend.Verify(ctx, ids)
}

func TestArchiveVerify_ChecksAndVerifiesOneBackend(t *testing.T) {
	srv, _, _ := newArchiveServer(t)
	live := archive.NewLive(nil)
	verified := false
	other := &fakeBackend{verify: archive.VerifyResult{Backend: "other"}}
	live.Store(swappingVerifier{fakeBackend: &fakeBackend{}, live: live, next: other, verified: &verified})
	srv.archiveBackend = live
	if rr := postJSON(t, srv, "/api/admin/archive/verify", `{}`); rr.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rr.Code, rr.Body.String())
	}
	if !verified {
		t.Fatal("verify ran on the backend swapped in after the capability check")
	}
}
