package ui

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
)

// rh156Backend retrieves a fixed payload for any segment.
type rh156Backend struct{ archive.NoneBackend }

func (rh156Backend) Capabilities() archive.Capabilities {
	return archive.Capabilities{Name: "s3", Archive: true, Retrieve: true}
}

func (rh156Backend) Retrieve(_ context.Context, ref archive.SegmentRef, outDir string) (archive.RetrieveResult, error) {
	p := filepath.Join(outDir, segments.ParquetFilename(ref.ID))
	if err := os.WriteFile(p, []byte("payload"), 0o644); err != nil {
		return archive.RetrieveResult{}, err
	}
	return archive.RetrieveResult{ParquetPath: p, Manifest: segments.Manifest{SegmentID: ref.ID, RowCount: 1, SizeBytes: 7}}, nil
}

type rh156Env struct {
	srv *Server
	cat *catalog.Catalog
	rec *audittest.Rec
	h   http.Handler
	dir string
}

func newRH156(t *testing.T, ttl time.Duration) rh156Env {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Open(context.Background(), filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	reg := facets.New(facets.Options{Catalog: cat})
	if err := reg.Load(context.Background(), config.Defaults()); err != nil {
		t.Fatal(err)
	}
	jm, err := jobs.New(jobs.Options{Catalog: cat})
	if err != nil {
		t.Fatal(err)
	}
	rec := audittest.NewWithCatalog(t, cat)
	s, err := New(Options{
		Catalog: cat, Facets: reg, Jobs: jm, DataDir: dir,
		ArchiveBackend: rh156Backend{}, Audit: rec.Recorder,
		Archive:        ArchiveInfo{Kind: "s3", Detail: "s3://logs/"},
		RehydrationTTL: ttl,
	})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Use(auth.Access(auth.AccessOptions{Audit: rec.Recorder, Router: r}))
	s.Register(r)
	return rh156Env{srv: s, cat: cat, rec: rec, h: r, dir: dir}
}

func (e rh156Env) do(method, path string, form url.Values) *httptest.ResponseRecorder {
	var req *http.Request
	if form != nil {
		req = httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		req = httptest.NewRequest(method, path, nil)
	}
	req.Header.Set("HX-Request", "true")
	rr := httptest.NewRecorder()
	e.h.ServeHTTP(rr, req)
	return rr
}

// lastRow is the newest successful audit row. Failure rows are written
// asynchronously, so they can land after a later success.
func (e rh156Env) lastRow(t *testing.T) catalog.AuditEvent {
	t.Helper()
	e.rec.Flush()
	rows := e.rec.Rows()
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i].Outcome == "success" {
			return rows[i]
		}
	}
	t.Fatalf("no successful audit rows in %+v", rows)
	return catalog.AuditEvent{}
}

func rh156Insert(t *testing.T, cat *catalog.Catalog, dir, id, state string, evict *time.Time) {
	t.Helper()
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	seg := catalog.Segment{
		ID: id, State: state, TimeStart: start, TimeEnd: start.Add(time.Hour), RowCount: 1, SizeBytes: 7, CreatedAt: start,
		S3URL: sql.NullString{String: "s3://logs/" + id, Valid: true},
	}
	if state == catalog.StateRehydrated {
		p := filepath.Join(dir, id+".parquet")
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		seg.LocalPath = sql.NullString{String: p, Valid: true}
	}
	if evict != nil {
		seg.EvictAfter = sql.NullTime{Time: evict.UTC(), Valid: true}
	}
	if err := cat.InsertSegment(context.Background(), seg); err != nil {
		t.Fatal(err)
	}
}

func TestSegmentRow156_Captions(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	base := catalog.Segment{ID: "s", State: catalog.StateRehydrated, LocalPath: sql.NullString{String: "/x", Valid: true}}
	at := func(t time.Time) catalog.Segment {
		s := base
		s.EvictAfter = sql.NullTime{Time: t, Valid: true}
		return s
	}
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		seg    catalog.Segment
		want   []string
		absent []string
	}{
		{"this year", at(time.Date(2026, 12, 16, 9, 12, 0, 0, time.UTC)),
			[]string{`until <time datetime="2026-12-16T09:12:00Z" title="2026-12-16 09:12:00 UTC">Dec 16, 09:12</time>`, `aria-label="Extend s"`}, nil},
		{"next year", at(time.Date(2027, 3, 3, 9, 12, 0, 0, time.UTC)), []string{">Mar 3, 2027, 09:12</time>"}, nil},
		{"pinned", base, []string{"kept until removed"}, []string{"Extend"}},
		{"expired", at(now.Add(-time.Minute)), []string{"expired, evicting soon", "Extend"}, nil},
	}
	for _, c := range cases {
		body, err := tmpl.render("fragments/admin_segment_row.html", toSegmentRowAt(c.seg, now))
		if err != nil {
			t.Fatal(err)
		}
		html := string(body)
		for _, w := range c.want {
			if !strings.Contains(html, w) {
				t.Errorf("%s: missing %q in %s", c.name, w, html)
			}
		}
		for _, a := range c.absent {
			if strings.Contains(html, a) {
				t.Errorf("%s: unexpected %q", c.name, a)
			}
		}
	}
	archived := catalog.Segment{ID: "a", State: catalog.StateArchived}
	body, _ := tmpl.render("fragments/admin_segment_row.html", toSegmentRowAt(archived, now))
	if !strings.Contains(string(body), `data-rh156-open="rehydrate"`) || strings.Contains(string(body), "rh156-limit") || strings.Contains(string(body), "hx-post") {
		t.Errorf("archived row = %s", body)
	}
}

func TestRehydrateDialog156_Rendering(t *testing.T) {
	e := newRH156(t, 14*24*time.Hour)
	d := e.srv.rehydrateDialog("admin", true)
	var values []string
	for _, p := range d.Presets {
		values = append(values, p.Value)
		if p.Default != (p.Value == "14") {
			t.Errorf("default on %s", p.Value)
		}
	}
	if strings.Join(values, ",") != "1,7,14,30,persistent" || d.Backend != "s3://logs/" {
		t.Fatalf("dialog = %+v", d)
	}
	if e.srv.rehydrateDialog("admin", false) != nil || e.srv.rehydrateDialog("tail", true) != nil {
		t.Fatal("dialog for a viewer or on tail")
	}

	rr := e.do(http.MethodGet, "/admin/segments", nil)
	if n := strings.Count(rr.Body.String(), `x-data="rehydrate156Dialog()"`); n != 1 {
		t.Fatalf("/admin/segments has %d dialogs", n)
	}
	if !strings.Contains(rr.Body.String(), `value="14" x-model="choice"`) || !strings.Contains(rr.Body.String(), `data-default="true"`) {
		t.Fatalf("dialog presets missing")
	}
	if n := strings.Count(e.do(http.MethodGet, "/admin", nil).Body.String(), "rehydrate156Dialog()"); n != 0 {
		t.Fatalf("/admin overview has %d dialogs", n)
	}

	tmpl, _ := loadTemplates(assets)
	body, _ := tmpl.render("search.html", pageData{Title: "Search", View: "search", Page: searchPage{}, Auth: authView{IsAdmin: true}, Rehydrate156: d})
	if strings.Count(string(body), "rehydrate156Dialog()") != 1 {
		t.Fatal("search has no dialog for an admin")
	}
	body, _ = tmpl.render("search.html", pageData{Title: "Search", View: "search", Page: searchPage{}, Rehydrate156: d})
	if strings.Contains(string(body), "rehydrate156Dialog()") {
		t.Fatal("search has a dialog for a viewer")
	}

	e.srv.SetRehydrationTTLDays(0)
	if e.srv.RehydrationTTLDays() != 7 {
		t.Fatal("0 means 7")
	}
}

func waitUIJob(t *testing.T, e rh156Env, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		seg, err := e.cat.GetSegment(context.Background(), id)
		if err == nil && seg.State == catalog.StateRehydrated {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("segment %s never rehydrated", id)
}

func TestAdminRehydrate156_KeepAndState(t *testing.T) {
	e := newRH156(t, 7*24*time.Hour)
	rh156Insert(t, e.cat, e.dir, "a1", catalog.StateArchived, nil)
	rh156Insert(t, e.cat, e.dir, "a2", catalog.StateArchived, nil)
	later := time.Now().Add(48 * time.Hour)
	rh156Insert(t, e.cat, e.dir, "r1", catalog.StateRehydrated, &later)

	if rr := e.do(http.MethodPost, "/ui/admin/segments/a1/rehydrate", url.Values{"keep": {"366"}}); rr.Code != http.StatusBadRequest {
		t.Fatalf("keep=366 = %d", rr.Code)
	}
	if rr := e.do(http.MethodPost, "/ui/admin/segments/r1/rehydrate", url.Values{"keep": {"1"}}); rr.Code != http.StatusConflict {
		t.Fatalf("rehydrated = %d", rr.Code)
	}
	before := time.Now().UTC()
	rr := e.do(http.MethodPost, "/ui/admin/segments/a1/rehydrate", url.Values{"keep": {"30"}})
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "job-indicator") {
		t.Fatalf("rehydrate = %d %s", rr.Code, rr.Body)
	}
	row := e.lastRow(t)
	if row.Action != "rehydrate.start" || row.TargetID != "a1" || !strings.Contains(row.DetailsJSON, `"ttl_days":30`) {
		t.Fatalf("audit = %+v", row)
	}
	waitUIJob(t, e, "a1")
	seg, _ := e.cat.GetSegment(context.Background(), "a1")
	want := before.Add(30 * rehydration.Day)
	if !seg.EvictAfter.Valid || seg.EvictAfter.Time.Before(want) || seg.EvictAfter.Time.After(want.Add(time.Minute)) {
		t.Fatalf("evict_after = %v", seg.EvictAfter)
	}

	if rr := e.do(http.MethodPost, "/ui/admin/segments/a2/rehydrate", url.Values{"keep": {"persistent"}}); rr.Code != http.StatusOK {
		t.Fatalf("persistent = %d", rr.Code)
	}
	waitUIJob(t, e, "a2")
	if seg, _ := e.cat.GetSegment(context.Background(), "a2"); seg.EvictAfter.Valid {
		t.Fatal("persistent rehydrate has a limit")
	}
}

func TestAdminRehydratedPatch156(t *testing.T) {
	e := newRH156(t, 7*24*time.Hour)
	limit := time.Now().UTC().Add(48 * time.Hour)
	rh156Insert(t, e.cat, e.dir, "p1", catalog.StateRehydrated, &limit)
	rh156Insert(t, e.cat, e.dir, "arch", catalog.StateArchived, nil)

	rr := e.do(http.MethodPatch, "/ui/admin/rehydrated/p1", url.Values{"extend": {"7"}})
	if rr.Code != http.StatusOK || !strings.HasPrefix(rr.Body.String(), `<tr id="segment-p1"`) {
		t.Fatalf("extend = %d %s", rr.Code, rr.Body)
	}
	seg, _ := e.cat.GetSegment(context.Background(), "p1")
	if d := seg.EvictAfter.Time.Sub(limit.Add(7 * rehydration.Day)); d > time.Second || d < -time.Second {
		t.Fatalf("extend: %v", seg.EvictAfter.Time)
	}
	row := e.lastRow(t)
	if row.Action != "rehydrated.extend" || row.TargetID != "p1" || !strings.Contains(row.DetailsJSON, `"before":{`) {
		t.Fatalf("audit = %+v", row)
	}

	cases := []struct {
		id     string
		form   url.Values
		status int
	}{
		{"p1", url.Values{"keep": {"7"}}, http.StatusBadRequest}, // the set operation isn't offered
		{"p1", url.Values{"extend": {"x"}}, http.StatusBadRequest},
		{"p1", url.Values{"extend": {"400"}}, http.StatusBadRequest},
		{"p1", url.Values{}, http.StatusBadRequest},
		{"nope", url.Values{"extend": {"1"}}, http.StatusNotFound},
		{"arch", url.Values{"extend": {"1"}}, http.StatusConflict},
	}
	for _, c := range cases {
		if rr := e.do(http.MethodPatch, "/ui/admin/rehydrated/"+c.id, c.form); rr.Code != c.status {
			t.Errorf("PATCH %s %v = %d %s", c.id, c.form, rr.Code, rr.Body)
		}
	}

	rr = e.do(http.MethodPatch, "/ui/admin/rehydrated/p1", url.Values{"keep": {"persistent"}})
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "kept until removed") || strings.Contains(rr.Body.String(), "Extend") {
		t.Fatalf("pin = %d %s", rr.Code, rr.Body)
	}
	if row := e.lastRow(t); row.Action != "rehydrated.pin" {
		t.Fatalf("pin audit = %s", row.Action)
	}
	if rr := e.do(http.MethodPatch, "/ui/admin/rehydrated/p1", url.Values{"extend": {"1"}}); rr.Code != http.StatusConflict {
		t.Fatalf("extend pinned = %d", rr.Code)
	}
}

func TestAdminRehydratedDelete156(t *testing.T) {
	e := newRH156(t, 0)
	rh156Insert(t, e.cat, e.dir, "d1", catalog.StateRehydrated, nil)
	unlock, _ := segmentlock.Lock(context.Background(), "d1")
	rr := e.do(http.MethodDelete, "/ui/admin/rehydrated/d1", nil)
	unlock()
	if rr.Code != http.StatusConflict {
		t.Fatalf("delete while locked = %d", rr.Code)
	}
	if rr := e.do(http.MethodDelete, "/ui/admin/rehydrated/d1", nil); rr.Code != http.StatusOK {
		t.Fatalf("delete = %d %s", rr.Code, rr.Body)
	}
	if row := e.lastRow(t); row.Action != "rehydrated.delete" || row.TargetID != "d1" || row.Outcome != "success" {
		t.Fatalf("audit = %+v", row)
	}
}

func TestAdminJob156_CompletionSwapsTheRow(t *testing.T) {
	e := newRH156(t, 0)
	rh156Insert(t, e.cat, e.dir, "j1", catalog.StateArchived, nil)
	rr := e.do(http.MethodPost, "/ui/admin/segments/j1/rehydrate", url.Values{"keep": {"1"}})
	if rr.Code != http.StatusOK {
		t.Fatalf("rehydrate = %d", rr.Code)
	}
	m := regexp.MustCompile(`/ui/admin/jobs/([^?"]+)\?`).FindStringSubmatch(rr.Body.String())
	if m == nil {
		t.Fatalf("no job in %s", rr.Body)
	}
	jobID := m[1]
	waitUIJob(t, e, "j1")
	var res *httptest.ResponseRecorder
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		res = e.do(http.MethodGet, "/ui/admin/jobs/"+jobID+"?segment_id=j1", nil)
		if res.Header().Get("HX-Retarget") != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if res.Header().Get("HX-Retarget") != "#segment-j1" || res.Header().Get("HX-Reswap") != "outerHTML" {
		t.Fatalf("headers = %v", res.Header())
	}
	if !strings.Contains(res.Body.String(), "until <time") {
		t.Fatalf("row = %s", res.Body)
	}
}
