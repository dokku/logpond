package ui

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/retention"
)

// #207: the Admin view shows the retention policy and archive settings
// from the last reload, and the handlers that make more than one backend
// call use one backend.

func TestAdminOverview_ShowsReloadedInfo(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	r := mountAdmin(t, s)
	s.retentionPolicy.(*retention.Manager).SetConfig(retention.ConfigLayer{
		MaxAge: "14d", MaxAgeSource: retention.SourceFile, MaxSize: "7GB", MaxSizeSource: retention.SourceFile,
	})
	s.SetArchiveInfo(ArchiveInfo{Kind: "s3", Detail: "s3://logs/rotated/", Bucket: "logs", Prefix: "rotated/"})

	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/admin", nil))
	html := rr.Body.String()
	for _, want := range []string{"7GB", "14d", "rotated/"} {
		if !strings.Contains(html, want) {
			t.Errorf("overview missing reloaded %q", want)
		}
	}
	if strings.Contains(html, "20GB") {
		t.Error("overview still shows the startup max_size")
	}
}

// probeSwapper swaps the live backend while it probes, like a reload
// landing mid-Test.
type probeSwapper struct {
	archive.NoneBackend
	live *archive.Live
	next archive.Backend
}

func (p probeSwapper) Probe(context.Context) error {
	p.live.Store(p.next)
	return nil
}

func (p probeSwapper) CapabilityDetail() archive.CapabilityDetail {
	return archive.CapabilityDetail{Backend: "script", Archive: "yes", Retrieve: "no", Verify: "no"}
}

type detailBackend struct {
	archive.NoneBackend
	archived *[]string
	mu       *sync.Mutex
}

func (d detailBackend) Capabilities() archive.Capabilities {
	return archive.Capabilities{Name: "s3", Archive: true, Retrieve: true, Verify: true}
}

func (d detailBackend) CapabilityDetail() archive.CapabilityDetail {
	return archive.CapabilityDetail{Backend: "s3", Archive: "yes", Retrieve: "yes", Verify: "yes"}
}

func (d detailBackend) Archive(_ context.Context, ref archive.SegmentRef) (archive.ArchiveResult, error) {
	d.mu.Lock()
	*d.archived = append(*d.archived, ref.ID)
	d.mu.Unlock()
	return archive.ArchiveResult{S3URL: "s3://x/" + ref.ID}, nil
}

func (d detailBackend) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(*d.archived)
}

func newDetailBackend() detailBackend {
	return detailBackend{archived: &[]string{}, mu: &sync.Mutex{}}
}

func TestAdminArchiveTest_ReportsTheBackendItProbed(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	live := archive.NewLive(nil)
	live.Store(probeSwapper{live: live, next: newDetailBackend()})
	s.archiveBackend = live
	r := mountAdmin(t, s)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/ui/admin/archive/test", nil))
	html := rr.Body.String()
	// The probed backend reports retrieve "no"; the swapped-in one "yes".
	if !strings.Contains(html, `retrieve <span class="cap cap-no">no</span>`) {
		t.Fatalf("Test result is not the probed backend's: %s", html)
	}
}

// gatedDetail blocks its Archive until release is closed.
type gatedDetail struct {
	detailBackend
	started, release chan struct{}
}

func (g gatedDetail) Archive(ctx context.Context, ref archive.SegmentRef) (archive.ArchiveResult, error) {
	close(g.started)
	<-g.release
	return g.detailBackend.Archive(ctx, ref)
}

func TestAdminSegmentArchive_KeepsBackendAcrossSwap(t *testing.T) {
	t.Parallel()
	s, cat := newAdminServer(t)
	jm, err := jobs.New(jobs.Options{Catalog: cat})
	if err != nil {
		t.Fatal(err)
	}
	s.jobs = jm
	first := gatedDetail{detailBackend: newDetailBackend(), started: make(chan struct{}), release: make(chan struct{})}
	second := newDetailBackend()
	live := archive.NewLive(first)
	s.archiveBackend = live

	start := time.Now().UTC().Add(-48 * time.Hour)
	if err := cat.InsertSegment(context.Background(), catalog.Segment{
		ID: "seg-1", State: catalog.StateSealed, TimeStart: start, TimeEnd: start.Add(time.Hour),
		RowCount: 1, SizeBytes: 1, CreatedAt: start,
		LocalPath: sql.NullString{String: "/tmp/seg-1.parquet", Valid: true},
		SealedAt:  sql.NullTime{Time: start.Add(2 * time.Hour), Valid: true},
	}); err != nil {
		t.Fatal(err)
	}
	r := mountAdmin(t, s)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/ui/admin/segments/seg-1/archive", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rr.Code, rr.Body.String())
	}
	<-first.started
	live.Store(second)
	close(first.release)
	deadline := time.Now().Add(3 * time.Second)
	for first.count() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("job never archived through the backend it started with")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if second.count() != 0 {
		t.Fatal("the swapped-in backend archived for a job started before the swap")
	}
}
