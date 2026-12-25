package ui

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/retention"
)

// rehydrate39Backend is an archive backend stub whose only behavior is
// its capabilities.
type rehydrate39Backend struct {
	archive.NoneBackend
	caps archive.Capabilities
}

func (b rehydrate39Backend) Capabilities() archive.Capabilities { return b.caps }

var rehydrate39Now = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)

// rehydrate39Segs returns n archived-only hourly segments starting at
// start, each 200 MB.
func rehydrate39Segs(start time.Time, n int) []catalog.Segment {
	out := make([]catalog.Segment, n)
	for i := range out {
		ts := start.Add(time.Duration(i) * time.Hour)
		out[i] = catalog.Segment{
			ID:         ts.Format("200601021504"),
			State:      catalog.StateArchived,
			TimeStart:  ts,
			TimeEnd:    ts.Add(time.Hour),
			SizeBytes:  200 << 20,
			ArchiveRef: sql.NullString{String: "ref", Valid: true},
		}
	}
	return out
}

func TestBuildRehydrateBanner_States(t *testing.T) {
	t.Parallel()
	april := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	segs := rehydrate39Segs(april, 14*24) // Apr 1-14
	job := catalog.Job{
		ID:           "reh-1",
		Type:         "rehydrate",
		State:        catalog.JobStateRunning,
		PayloadJSON:  fmt.Sprintf(`{"segments":[%q,%q]}`, segs[0].ID, segs[1].ID),
		ProgressJSON: sql.NullString{String: `{"completed":4,"total":14}`, Valid: true},
	}
	now := time.Date(2026, 5, 20, 0, 0, 0, 0, time.UTC) // Apr 14 is past the 30d cutoff
	other := catalog.Job{ID: "reh-2", Type: "rehydrate", State: catalog.JobStateRunning, PayloadJSON: `{"segments":["209901010000"]}`}

	if b := buildRehydrateBanner(nil, true, nil, "30d", now); b != nil {
		t.Errorf("no archived segments: got %+v, want nil", b)
	}

	offer := buildRehydrateBanner(segs, true, []catalog.Job{other}, "30d", now)
	if offer.State != rehydrateStateOffer {
		t.Fatalf("state %q, want offer", offer.State)
	}
	if offer.Headline != "Older than 30d not in local storage." {
		t.Errorf("headline %q", offer.Headline)
	}
	if offer.Span != "Apr 1-14" || offer.Size != "~65.6 GB" || offer.Segments != 336 {
		t.Errorf("span %q size %q segments %d", offer.Span, offer.Size, offer.Segments)
	}
	if offer.From != "2026-04-01T00:00:00Z" || offer.To != "2026-04-15T00:00:00Z" {
		t.Errorf("request range %s - %s", offer.From, offer.To)
	}

	running := buildRehydrateBanner(segs, true, []catalog.Job{other, job}, "30d", now)
	if running.State != rehydrateStateRunning || running.JobID != "reh-1" || running.Completed != 4 || running.Total != 14 || running.Percent() != 28 {
		t.Errorf("running: %+v", running)
	}

	unsupported := buildRehydrateBanner(segs, false, []catalog.Job{job}, "30d", now)
	if unsupported.State != rehydrateStateUnsupported {
		t.Errorf("unsupported: state %q", unsupported.State)
	}
}

func TestBuildRehydrateBanner_HeadlineNamesSpanWhenAgeDoesNotExplainIt(t *testing.T) {
	t.Parallel()
	// Archived data newer than max_age (evicted by max_size) or no
	// max_age at all: name the span instead of claiming an age.
	recent := rehydrate39Segs(rehydrate39Now.Add(-48*time.Hour), 3)
	for _, maxAge := range []string{"30d", "", "bogus"} {
		b := buildRehydrateBanner(recent, true, nil, maxAge, rehydrate39Now)
		if b.Headline != "May 10 14:00-17:00 UTC is not in local storage." {
			t.Errorf("max_age %q: headline %q", maxAge, b.Headline)
		}
	}
}

func TestRehydrateSpanLabel(t *testing.T) {
	t.Parallel()
	d := func(y int, m time.Month, day, h int) time.Time { return time.Date(y, m, day, h, 0, 0, 0, time.UTC) }
	cases := []struct {
		start, end time.Time
		want       string
	}{
		{d(2026, 4, 1, 0), d(2026, 4, 15, 0), "Apr 1-14"},
		{d(2026, 3, 28, 0), d(2026, 4, 4, 0), "Mar 28 - Apr 3"},
		{d(2026, 4, 1, 10), d(2026, 4, 1, 14), "Apr 1 10:00-14:00 UTC"},
		{d(2026, 4, 1, 10), d(2026, 4, 2, 0), "Apr 1 10:00-24:00 UTC"},
		{d(2025, 4, 1, 0), d(2025, 4, 15, 0), "Apr 1-14, 2025"},
		{d(2025, 12, 28, 0), d(2026, 1, 3, 0), "Dec 28, 2025 - Jan 2, 2026"},
	}
	for _, c := range cases {
		if got := rehydrateSpanLabel(c.start, c.end, rehydrate39Now); got != c.want {
			t.Errorf("%s - %s: got %q, want %q", c.start, c.end, got, c.want)
		}
	}
}

func TestRehydrateApproxBytes(t *testing.T) {
	t.Parallel()
	for n, want := range map[int64]string{
		0:                             "0 B",
		512:                           "512 B",
		1536:                          "1.5 KB",
		2_791_728_742:                 "2.6 GB",
		5 * 1024 * 1024 * 1024 * 1024: "5.0 TB",
	} {
		if got := rehydrateApproxBytes(n); got != want {
			t.Errorf("%d: got %q, want %q", n, got, want)
		}
	}
}

// TestRehydrateBanner_ReadsCatalogAndBackend runs the server-side
// lookup against a real catalog for each backend capability.
func TestRehydrateBanner_ReadsCatalogAndBackend(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	old := time.Now().UTC().Add(-40 * 24 * time.Hour).Truncate(time.Hour)
	for _, seg := range rehydrate39Segs(old, 3) {
		if err := cat.InsertSegment(ctx, seg); err != nil {
			t.Fatal(err)
		}
	}
	newServer := func(b archive.Backend) *Server {
		s, err := New(Options{Catalog: cat, ArchiveBackend: b, RetentionPolicy: retention158Manager(t, cat, retention.ConfigLayer{MaxAge: "30d", MaxAgeSource: retention.SourceFile}, nil)})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	retrieve := rehydrate39Backend{caps: archive.Capabilities{Name: "script", Retrieve: true}}
	noRetrieve := rehydrate39Backend{caps: archive.Capabilities{Name: "script"}}

	if b := newServer(retrieve).rehydrateBanner(ctx, time.Now().Add(-time.Hour), time.Now()); b != nil {
		t.Errorf("local range: got %+v, want nil", b)
	}
	wide := func(s *Server) *rehydrateBannerView {
		return s.rehydrateBanner(ctx, old.Add(-time.Hour), time.Now())
	}
	if b := wide(newServer(retrieve)); b == nil || b.State != rehydrateStateOffer || b.Segments != 3 || b.Size != "~600.0 MB" {
		t.Errorf("retrieve backend: %+v", b)
	}
	for name, backend := range map[string]archive.Backend{"no retrieve": noRetrieve, "none": archive.NoneBackend{}, "nil": nil} {
		if b := wide(newServer(backend)); b == nil || b.State != rehydrateStateUnsupported {
			t.Errorf("%s: %+v", name, b)
		}
	}
}

// TestResultList_RendersRehydrateBanner checks each server-rendered
// state in the results-above-list slot.
func TestResultList_RendersRehydrateBanner(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	render := func(b *rehydrateBannerView) string {
		out, err := tmpl.render("fragments/result_list.html", resultsView{Rehydrate: b, IsAdmin: true})
		if err != nil {
			t.Fatalf("render: %v", err)
		}
		return string(out)
	}
	if html := render(nil); strings.Contains(html, "rh39") {
		t.Errorf("no banner expected:\n%s", html)
	}
	base := rehydrateBannerView{
		Headline: "Older than 30d not in local storage.", Span: "Apr 1-14", Size: "~2.6 GB",
		From: "2026-04-01T00:00:01Z", To: "2026-04-14T23:59:59Z", Segments: 14,
	}

	offer := base
	offer.State = rehydrateStateOffer
	html := render(&offer)
	for _, want := range []string{
		`data-state="offer"`, `data-from="2026-04-01T00:00:01Z"`,
		`Older than 30d not in local storage.`, `Rehydrate Apr 1-14 (~2.6 GB)</button>`,
		`<div class="rh39-row" x-show="state === 'offer'">`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("offer: missing %q", want)
		}
	}
	// #157: a viewer is told to ask an admin, with no button.
	viewer, err := tmpl.render("fragments/result_list.html", resultsView{Rehydrate: &offer})
	if err != nil {
		t.Fatal(err)
	}
	if v := string(viewer); !strings.Contains(v, "Older than 30d not in local storage. Ask an admin to rehydrate this range.") || strings.Contains(v, "Rehydrate Apr 1-14 (~2.6 GB)</button>") {
		t.Errorf("viewer offer:\n%s", v)
	}
	if banner, empty := strings.Index(html, `class="rh39`), strings.Index(html, "empty-state"); banner < 0 || banner > empty {
		t.Errorf("banner not above the empty state (banner=%d, empty=%d)", banner, empty)
	}

	running := base
	running.State, running.JobID, running.Completed, running.Total = rehydrateStateRunning, "reh-1", 4, 14
	html = render(&running)
	for _, want := range []string{
		`data-job="reh-1"`, `Rehydrating Apr 1-14`, `4 of 14 segments`,
		`role="progressbar" aria-label="Rehydrating Apr 1-14"`, `aria-valuemax="14" aria-valuenow="4"`,
		`style="width: 28%"`, `<div class="rh39-col" x-show="state === 'running'">`,
		`<div class="rh39-row" x-show="state === 'offer'" style="display: none">`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("running: missing %q", want)
		}
	}

	unsupported := base
	unsupported.State = rehydrateStateUnsupported
	html = render(&unsupported)
	for _, want := range []string{
		`class="rh39 rh39-warn"`,
		`<div class="rh39-row" x-show="state === 'unsupported'">`,
		`Older than 30d not in local storage. This archive backend can't retrieve segments.`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("unsupported: missing %q", want)
		}
	}
}

// BenchmarkRehydrateBanner measures what the banner adds to /ui/query:
// a catalog of a year of hourly segments, the older half archived with
// no local file, and one unfinished rehydrate job.
func BenchmarkRehydrateBanner(b *testing.B) {
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(b.TempDir(), "catalog.db"), nil)
	if err != nil {
		b.Fatal(err)
	}
	defer cat.Close()
	now := time.Now().UTC().Truncate(time.Hour)
	const hours = 365 * 24
	for i, seg := range rehydrate39Segs(now.Add(-hours*time.Hour), hours) {
		if i >= hours/2 {
			seg.State = catalog.StateSealed
			seg.ArchiveRef = sql.NullString{}
			seg.LocalPath = sql.NullString{String: "/data/x.parquet", Valid: true}
		}
		if err := cat.InsertSegment(ctx, seg); err != nil {
			b.Fatal(err)
		}
	}
	if err := cat.InsertJob(ctx, catalog.Job{ID: "reh-x", Type: "rehydrate", State: catalog.JobStateRunning, PayloadJSON: `{"segments":["000000000000"]}`}); err != nil {
		b.Fatal(err)
	}
	s, err := New(Options{Catalog: cat, ArchiveBackend: rehydrate39Backend{caps: archive.Capabilities{Name: "script", Retrieve: true}}, RetentionPolicy: retention158Manager(b, cat, retention.ConfigLayer{MaxAge: "180d", MaxAgeSource: retention.SourceFile}, nil)})
	if err != nil {
		b.Fatal(err)
	}
	for _, c := range []struct {
		name string
		back time.Duration
		want bool
	}{
		{"local_1h", time.Hour, false},
		{"local_7d", 7 * 24 * time.Hour, false},
		{"archived_200d", 200 * 24 * time.Hour, true},
		{"archived_365d", 365 * 24 * time.Hour, true},
	} {
		b.Run(c.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if got := s.rehydrateBanner(ctx, now.Add(-c.back), now); (got != nil) != c.want {
					b.Fatalf("banner %v, want %v", got != nil, c.want)
				}
			}
		})
	}
}
