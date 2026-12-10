package ui

import (
	"context"
	"database/sql"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

var archiveJobIDRe = regexp.MustCompile(`/ui/admin/jobs/([^?"]+)\?`)

// TestAdminSegmentArchive179_Audit checks that the Segments tab archive
// action is recorded as the API's archive.run with the segment as the
// target, on success and on failure.
func TestAdminSegmentArchive179_Audit(t *testing.T) {
	e := newRH156(t, 0)
	start := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	p := filepath.Join(e.dir, "s1.parquet")
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := e.cat.InsertSegment(context.Background(), catalog.Segment{
		ID: "s1", State: catalog.StateSealed, TimeStart: start, TimeEnd: start.Add(time.Hour),
		RowCount: 1, SizeBytes: 1, CreatedAt: start, LocalPath: sql.NullString{String: p, Valid: true},
	}); err != nil {
		t.Fatal(err)
	}

	rr := e.do(http.MethodPost, "/ui/admin/segments/s1/archive", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("archive = %d %s", rr.Code, rr.Body)
	}
	m := archiveJobIDRe.FindStringSubmatch(rr.Body.String())
	if m == nil {
		t.Fatalf("no job id in %s", rr.Body)
	}
	waitJobDone(t, e, m[1])
	row := e.lastRow(t)
	if row.Action != "archive.run" || row.TargetType != "segment" || row.TargetID != "s1" || row.TargetName != "s1" {
		t.Fatalf("audit = %+v", row)
	}

	if rr := e.do(http.MethodPost, "/ui/admin/segments/missing/archive", nil); rr.Code != http.StatusNotFound {
		t.Fatalf("missing = %d", rr.Code)
	}
	e.rec.Flush()
	var failure *catalog.AuditEvent
	for _, r := range e.rec.Rows() {
		if r.Outcome == "failure" {
			r := r
			failure = &r
		}
	}
	if failure == nil {
		t.Fatal("no failure row")
	}
	if failure.Action != "archive.run" || failure.TargetType != "segment" || failure.TargetID != "missing" || failure.Status != http.StatusNotFound {
		t.Fatalf("failure audit = %+v", *failure)
	}
}

// waitJobDone waits for a background job to finish so it doesn't
// outlive the test's catalog.
func waitJobDone(t *testing.T, e rh156Env, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		j, err := e.srv.jobs.Get(context.Background(), id)
		if err == nil && (j.State == catalog.JobStateCompleted || j.State == catalog.JobStateFailed) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job %s never finished", id)
}
