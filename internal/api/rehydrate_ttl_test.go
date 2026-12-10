package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
)

// countingBackend counts retrieves.
type countingBackend struct {
	*retrieveBackend
	calls atomic.Int32
}

func (b *countingBackend) Retrieve(ctx context.Context, ref archive.SegmentRef, outDir string) (archive.RetrieveResult, error) {
	b.calls.Add(1)
	return b.retrieveBackend.Retrieve(ctx, ref, outDir)
}

func ttl156Server(t *testing.T) (*Server, *catalog.Catalog, *countingBackend, *audittest.Rec, string) {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Open(context.Background(), filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	jm, err := jobs.New(jobs.Options{Catalog: cat})
	if err != nil {
		t.Fatal(err)
	}
	rec := audittest.NewWithCatalog(t, cat)
	be := &countingBackend{retrieveBackend: newRetrieveBackend()}
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer:         buf,
		Metrics:        metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors:     map[string]*ingest.Extractor{},
		Catalog:        cat,
		ArchiveBackend: be,
		Jobs:           jm,
		DataDir:        dir,
		RehydrationTTL: 7 * 24 * time.Hour,
		Audit:          rec.Recorder,
	})
	return srv, cat, be, rec, dir
}

func ttl156Archived(t *testing.T, cat *catalog.Catalog, be *countingBackend, id string) {
	t.Helper()
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	registerArchivedSegment(t, cat, be.retrieveBackend, id, start, start.Add(time.Hour), []byte("payload-"+id))
}

// ttl156Rehydrated adds a rehydrated segment with a file on disk.
func ttl156Rehydrated(t *testing.T, cat *catalog.Catalog, dir, id string, evict *time.Time) {
	t.Helper()
	p := filepath.Join(dir, "rehydrated", segments.ParquetFilename(id))
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	if err := os.WriteFile(p, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	seg := catalog.Segment{
		ID: id, State: catalog.StateRehydrated, TimeStart: start, TimeEnd: start.Add(time.Hour),
		RowCount: 1, SizeBytes: 7, CreatedAt: start,
		LocalPath: sql.NullString{String: p, Valid: true},
		S3URL:     sql.NullString{String: "s3://bkt/" + id, Valid: true},
	}
	if evict != nil {
		seg.EvictAfter = sql.NullTime{Time: evict.UTC(), Valid: true}
	}
	if err := cat.InsertSegment(context.Background(), seg); err != nil {
		t.Fatal(err)
	}
}

func waitJob(t *testing.T, srv *Server, id string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		v, err := srv.jobs.Get(context.Background(), id)
		if err == nil && (v.State == "completed" || v.State == "failed") {
			return v.State
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job %s never finished", id)
	return ""
}

func rehydrateJob(t *testing.T, srv *Server, body string) string {
	t.Helper()
	rr := postJSON(t, srv, "/api/rehydrate", body)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("rehydrate = %d %s", rr.Code, rr.Body)
	}
	var resp rehydrateResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	return waitJob(t, srv, resp.JobID)
}

func errCode(t *testing.T, body []byte) string {
	t.Helper()
	var e promote154ErrBody
	_ = json.Unmarshal(body, &e)
	return e.Error.Code
}

func TestRehydrate156_Validation(t *testing.T) {
	srv, cat, be, _, _ := ttl156Server(t)
	ttl156Archived(t, cat, be, "v1")
	cases := map[string]struct {
		body   string
		status int
		code   string
	}{
		"too long":        {`{"segment_id":"v1","ttl_days":366}`, 400, "invalid_ttl_days"},
		"negative":        {`{"segment_id":"v1","ttl_days":-1}`, 400, "invalid_ttl_days"},
		"both":            {`{"segment_id":"v1","ttl_days":7,"persistent":true}`, 400, "bad_request"},
		"max is accepted": {`{"segment_id":"v1","ttl_days":365}`, 202, ""},
	}
	for name, c := range cases {
		rr := postJSON(t, srv, "/api/rehydrate", c.body)
		if rr.Code != c.status || (c.code != "" && errCode(t, rr.Body.Bytes()) != c.code) {
			t.Errorf("%s: %d %s", name, rr.Code, rr.Body)
		}
		if rr.Code == http.StatusAccepted {
			var resp rehydrateResponse
			_ = json.Unmarshal(rr.Body.Bytes(), &resp)
			waitJob(t, srv, resp.JobID)
		}
	}
}

func TestRehydrate156_TTLDaysReachesEvictAfter(t *testing.T) {
	srv, cat, be, rec, _ := ttl156Server(t)
	ttl156Archived(t, cat, be, "d1")
	before := time.Now().UTC()
	if st := rehydrateJob(t, srv, `{"segment_id":"d1","ttl_days":30}`); st != "completed" {
		t.Fatalf("job %s", st)
	}
	seg, _ := cat.GetSegment(context.Background(), "d1")
	want := before.Add(30 * rehydration.Day)
	if !seg.EvictAfter.Valid || seg.EvictAfter.Time.Before(want) || seg.EvictAfter.Time.After(want.Add(time.Minute)) {
		t.Fatalf("evict_after = %v, want about %v", seg.EvictAfter, want)
	}
	rec.Flush()
	rows := rec.Rows()
	if len(rows) == 0 || rows[0].Action != "rehydrate.start" || rows[0].TargetID != "d1" ||
		!strings.Contains(rows[0].DetailsJSON, `"ttl_days":30`) || !strings.Contains(rows[0].DetailsJSON, `"segment_count":1`) {
		t.Fatalf("audit rows = %+v", rows)
	}
}

func TestRehydrate156_BumpOnlyLengthens(t *testing.T) {
	srv, cat, be, _, dir := ttl156Server(t)
	long := time.Now().UTC().Add(30 * rehydration.Day)
	ttl156Rehydrated(t, cat, dir, "long", &long)
	ttl156Rehydrated(t, cat, dir, "pinned", nil)

	rehydrateJob(t, srv, `{"segment_id":"long","ttl_days":1}`)
	rehydrateJob(t, srv, `{"segment_id":"pinned","ttl_days":1}`)
	if n := be.calls.Load(); n != 0 {
		t.Fatalf("downloaded %d times", n)
	}
	seg, _ := cat.GetSegment(context.Background(), "long")
	if !seg.EvictAfter.Time.Equal(long) {
		t.Fatalf("shortened: %v", seg.EvictAfter.Time)
	}
	seg, _ = cat.GetSegment(context.Background(), "pinned")
	if seg.EvictAfter.Valid {
		t.Fatal("un-pinned")
	}
}

func TestRehydrate156_OverlappingJobsEndPinned(t *testing.T) {
	srv, cat, be, _, _ := ttl156Server(t)
	ttl156Archived(t, cat, be, "o1")
	// Hold the segment so both jobs queue on it, then let them race.
	unlock, _ := segmentlock.Lock(context.Background(), "o1")
	ids := []string{}
	for _, body := range []string{`{"segment_id":"o1","persistent":true}`, `{"segment_id":"o1","ttl_days":1}`} {
		rr := postJSON(t, srv, "/api/rehydrate", body)
		var resp rehydrateResponse
		_ = json.Unmarshal(rr.Body.Bytes(), &resp)
		ids = append(ids, resp.JobID)
	}
	time.Sleep(50 * time.Millisecond)
	unlock()
	for _, id := range ids {
		if st := waitJob(t, srv, id); st != "completed" {
			t.Fatalf("job %s %s", id, st)
		}
	}
	if n := be.calls.Load(); n != 1 {
		t.Fatalf("retrieved %d times", n)
	}
	seg, _ := cat.GetSegment(context.Background(), "o1")
	if seg.State != catalog.StateRehydrated || seg.EvictAfter.Valid {
		t.Fatalf("want pinned rehydrated: %+v", seg)
	}
}

func patchRehydrated(t *testing.T, srv *Server, id, body string) (int, []byte) {
	t.Helper()
	rr := promote154Do(t, srv, http.MethodPatch, "/api/rehydrated/"+id, body)
	return rr.Code, rr.Body.Bytes()
}

func TestPatchRehydrated(t *testing.T) {
	srv, cat, be, rec, dir := ttl156Server(t)
	limit := time.Now().UTC().Add(3 * rehydration.Day)
	ttl156Rehydrated(t, cat, dir, "p1", &limit)
	ttl156Rehydrated(t, cat, dir, "pin", nil)
	ttl156Archived(t, cat, be, "arch")

	code, body := patchRehydrated(t, srv, "p1", `{"extend_days":7}`)
	if code != 200 {
		t.Fatalf("extend = %d %s", code, body)
	}
	var v segmentView
	_ = json.Unmarshal(body, &v)
	if v.EvictAfter == nil || v.Persistent {
		t.Fatalf("view = %+v", v)
	}
	got, _ := time.Parse(time.RFC3339, *v.EvictAfter)
	if d := got.Sub(limit.Add(7 * rehydration.Day)); d > time.Second || d < -time.Second {
		t.Fatalf("extend added to the limit wrongly: %v", got)
	}
	rec.Flush()
	rows := rec.Rows()
	last := rows[len(rows)-1]
	if last.Action != "rehydrated.extend" || last.TargetID != "p1" || !strings.Contains(last.DetailsJSON, `"extend_days":7`) ||
		!strings.Contains(last.DetailsJSON, `"before":{`) || !strings.Contains(last.DetailsJSON, `"evict_after"`) {
		t.Fatalf("audit row = %+v", last)
	}

	code, body = patchRehydrated(t, srv, "p1", `{"persistent":true}`)
	_ = json.Unmarshal(body, &v)
	if code != 200 || !v.Persistent || v.EvictAfter != nil {
		t.Fatalf("pin = %d %s", code, body)
	}
	code, body = patchRehydrated(t, srv, "pin", `{"persistent":false,"ttl_days":2}`)
	_ = json.Unmarshal(body, &v)
	if code != 200 || v.Persistent || v.EvictAfter == nil {
		t.Fatalf("set_limit = %d %s", code, body)
	}
	rec.Flush()
	rows = rec.Rows()
	if rows[len(rows)-2].Action != "rehydrated.pin" || rows[len(rows)-1].Action != "rehydrated.set_limit" {
		t.Fatalf("actions: %s %s", rows[len(rows)-2].Action, rows[len(rows)-1].Action)
	}

	cases := []struct {
		id, body string
		status   int
		code     string
	}{
		{"p1", `{"extend_days":1}`, 409, "segment_persistent"},
		{"pin", `{"extend_days":400}`, 400, "invalid_ttl_days"},
		{"pin", `{"extend_days":364}`, 400, "invalid_ttl_days"}, // 2 days left + 364 > 365
		{"pin", `{"persistent":false,"ttl_days":0}`, 400, "invalid_ttl_days"},
		{"pin", `{}`, 400, "bad_request"},
		{"pin", `{"ttl_days":3}`, 400, "bad_request"},
		{"pin", `{"persistent":false}`, 400, "bad_request"},
		{"pin", `{"extend_days":1,"persistent":true}`, 400, "bad_request"},
		{"pin", `not json`, 400, "bad_request"},
		{"arch", `{"persistent":true}`, 404, "not_found"},
		{"nope", `{"persistent":true}`, 404, "not_found"},
	}
	for _, c := range cases {
		code, body := patchRehydrated(t, srv, c.id, c.body)
		if code != c.status || errCode(t, body) != c.code {
			t.Errorf("PATCH %s %s = %d %s", c.id, c.body, code, body)
		}
	}
	// An empty body names the three accepted shapes.
	for _, b := range []string{"", "  \n"} {
		code, body := patchRehydrated(t, srv, "pin", b)
		if code != 400 || errCode(t, body) != "bad_request" || !strings.Contains(string(body), `{\"extend_days\": N}`) {
			t.Errorf("PATCH empty %q = %d %s", b, code, body)
		}
	}
	// An unparseable body is still named and targeted.
	rec.Flush()
	rows = rec.Rows()
	found := false
	for _, r := range rows {
		if r.Outcome == "failure" && r.Action == "rehydrated.extend" && r.TargetID == "pin" && r.ErrorCode == "bad_request" {
			found = true
		}
	}
	if !found {
		t.Fatalf("no named failure row: %+v", rows)
	}
}

func TestDeleteRehydrated156_BusyWhileRehydrating(t *testing.T) {
	srv, cat, _, _, dir := ttl156Server(t)
	ttl156Rehydrated(t, cat, dir, "l1", nil)
	unlock, _ := segmentlock.Lock(context.Background(), "l1")
	defer unlock()
	rr := promote154Do(t, srv, http.MethodDelete, "/api/rehydrated/l1", "")
	if rr.Code != http.StatusConflict || errCode(t, rr.Body.Bytes()) != "segment_busy" || !strings.Contains(rr.Body.String(), "segment is busy") {
		t.Fatalf("delete while locked = %d %s", rr.Code, rr.Body)
	}
}

func TestEvictor156_ExtendedSurvivesAndLockedSkipped(t *testing.T) {
	srv, cat, _, rec, dir := ttl156Server(t)
	now := time.Now().UTC()
	past := now.Add(-time.Minute)
	ttl156Rehydrated(t, cat, dir, "e1", &past)
	ttl156Rehydrated(t, cat, dir, "e2", &past)
	if code, body := patchRehydrated(t, srv, "e1", `{"extend_days":1}`); code != 200 {
		t.Fatalf("extend %d %s", code, body)
	}
	ev := NewEvictor(EvictorOptions{Catalog: cat, Audit: rec.Recorder})
	unlock, _ := segmentlock.Lock(context.Background(), "e2")
	n, err := ev.Sweep(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("sweep with e2 locked: %d %v", n, err)
	}
	unlock()
	n, err = ev.Sweep(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	if seg, _ := cat.GetSegment(context.Background(), "e1"); seg.State != catalog.StateRehydrated {
		t.Fatal("extended segment evicted")
	}
	if seg, _ := cat.GetSegment(context.Background(), "e2"); seg.State != catalog.StateArchived {
		t.Fatal("expired segment kept")
	}
	rec.Flush()
	rows := rec.Rows()
	last := rows[len(rows)-1]
	if last.Action != "rehydrated.evict" || last.TargetID != "e2" || !strings.Contains(last.DetailsJSON, `"evict_after"`) {
		t.Fatalf("evict row = %+v", last)
	}
}

func TestSegments156_PersistentField(t *testing.T) {
	srv, cat, _, _, dir := ttl156Server(t)
	ttl156Rehydrated(t, cat, dir, "s1", nil)
	rr := promote154Do(t, srv, http.MethodGet, "/api/segments", "")
	if !strings.Contains(rr.Body.String(), `"persistent":true`) {
		t.Fatalf("segments = %s", rr.Body)
	}
}

func TestServer156_RehydrationTTLDaysSetter(t *testing.T) {
	srv, _, _, _, _ := ttl156Server(t)
	if srv.RehydrationTTLDays() != 7 {
		t.Fatalf("default %d", srv.RehydrationTTLDays())
	}
	srv.SetRehydrationTTLDays(14)
	if srv.RehydrationTTLDays() != 14 {
		t.Fatal("setter")
	}
	srv.SetRehydrationTTLDays(0)
	if srv.RehydrationTTLDays() != 7 {
		t.Fatal("0 means 7")
	}
}

// An Extend that lands after the sweep listed an expired segment, and
// before it claims it, keeps the segment: the claim's compare on
// evict_after fails. The evictor's clock runs right after the list, so
// the Extend goes in there.
func TestEvictor156_ExtendBetweenListAndClaimSurvives(t *testing.T) {
	srv, cat, _, rec, dir := ttl156Server(t)
	past := time.Now().UTC().Add(-time.Minute)
	ttl156Rehydrated(t, cat, dir, "e3", &past)
	ev := NewEvictor(EvictorOptions{Catalog: cat, Audit: rec.Recorder, Now: func() time.Time {
		if code, body := patchRehydrated(t, srv, "e3", `{"extend_days":1}`); code != 200 {
			t.Errorf("extend %d %s", code, body)
		}
		return time.Now().UTC()
	}})
	n, err := ev.Sweep(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	seg, _ := cat.GetSegment(context.Background(), "e3")
	if seg.State != catalog.StateRehydrated || !seg.EvictAfter.Valid || !seg.EvictAfter.Time.After(time.Now()) {
		t.Fatalf("extended segment = %+v", seg)
	}
	if _, err := os.Stat(seg.LocalPath.String); err != nil {
		t.Fatalf("file removed: %v", err)
	}
}

// postRehydrate starts a rehydrate job and returns its ID without
// waiting for it.
func postRehydrate(t *testing.T, srv *Server, body string) string {
	t.Helper()
	rr := postJSON(t, srv, "/api/rehydrate", body)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("rehydrate = %d %s", rr.Code, rr.Body)
	}
	var resp rehydrateResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	return resp.JobID
}

// An Extend that lands between a rehydrate request and its job reaching
// the segment isn't shortened by the job's shorter choice.
func TestRehydrate156_ExtendBeforeJobIsNotShortened(t *testing.T) {
	srv, cat, be, _, dir := ttl156Server(t)
	soon := time.Now().UTC().Add(2 * rehydration.Day)
	ttl156Rehydrated(t, cat, dir, "x1", &soon)
	unlock, _ := segmentlock.Lock(context.Background(), "x1")
	job := postRehydrate(t, srv, `{"segment_id":"x1","ttl_days":3}`)
	if code, body := patchRehydrated(t, srv, "x1", `{"extend_days":30}`); code != 200 {
		t.Fatalf("extend %d %s", code, body)
	}
	extended, _ := cat.GetSegment(context.Background(), "x1")
	unlock()
	if st := waitJob(t, srv, job); st != "completed" {
		t.Fatalf("job %s", st)
	}
	seg, _ := cat.GetSegment(context.Background(), "x1")
	if !seg.EvictAfter.Time.Equal(extended.EvictAfter.Time) || be.calls.Load() != 0 {
		t.Fatalf("evict_after = %v, want %v (retrieves %d)", seg.EvictAfter.Time, extended.EvictAfter.Time, be.calls.Load())
	}
}

// A segment evicted between a rehydrate request and its job reaching it
// is retrieved again with the job's choice.
func TestRehydrate156_EvictedBeforeJobIsRetrieved(t *testing.T) {
	srv, cat, be, _, _ := ttl156Server(t)
	ttl156Archived(t, cat, be, "y1")
	if st := rehydrateJob(t, srv, `{"segment_id":"y1","ttl_days":1}`); st != "completed" {
		t.Fatalf("first job %s", st)
	}
	unlock, _ := segmentlock.Lock(context.Background(), "y1")
	job := postRehydrate(t, srv, `{"segment_id":"y1","ttl_days":7}`)
	seg, _ := cat.GetSegment(context.Background(), "y1")
	if err := rehydration.Evict(context.Background(), cat, seg); err != nil {
		t.Fatal(err)
	}
	before := time.Now().UTC()
	unlock()
	if st := waitJob(t, srv, job); st != "completed" {
		t.Fatalf("job %s", st)
	}
	seg, _ = cat.GetSegment(context.Background(), "y1")
	want := before.Add(7 * rehydration.Day)
	if seg.State != catalog.StateRehydrated || be.calls.Load() != 2 ||
		seg.EvictAfter.Time.Before(want) || seg.EvictAfter.Time.After(want.Add(time.Minute)) {
		t.Fatalf("seg = %s %v (retrieves %d)", seg.State, seg.EvictAfter.Time, be.calls.Load())
	}
	if _, err := os.Stat(seg.LocalPath.String); err != nil {
		t.Fatalf("file missing: %v", err)
	}
}
