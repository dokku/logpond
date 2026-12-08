package catalog

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

func TestArchivedOnlyInRange_PicksArchivedSegmentsWithoutLocalFile(t *testing.T) {
	cat := openTestCatalog(t)
	ctx := context.Background()
	base := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	ref := sql.NullString{String: "s3://b/k", Valid: true}
	local := sql.NullString{String: "/data/x.parquet", Valid: true}
	for _, s := range []Segment{
		{ID: "a0", State: StateArchived, S3URL: ref},                   // 00:00-00:59, before the range
		{ID: "a1", State: StateArchived, S3URL: ref},                   // 01-02
		{ID: "a2", State: StateArchived, S3URL: ref, LocalPath: local}, // 02-03, local copy kept
		{ID: "a3", State: StateRehydrated, S3URL: ref, LocalPath: local},
		{ID: "a4", State: StateArchived, ArchiveRef: ref}, // 04-05
		{ID: "a5", State: StateSealed, LocalPath: local},
		{ID: "a6", State: StateArchived, S3URL: ref}, // 06:00-06:59, after the range
	} {
		i := int(s.ID[1] - '0')
		s.TimeStart = base.Add(time.Duration(i) * time.Hour)
		s.TimeEnd = s.TimeStart.Add(59 * time.Minute)
		s.SizeBytes = 100
		if err := cat.InsertSegment(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	got, err := cat.ArchivedOnlyInRange(ctx, base.Add(time.Hour), base.Add(5*time.Hour+59*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, s := range got {
		ids = append(ids, s.ID)
	}
	if len(ids) != 2 || ids[0] != "a1" || ids[1] != "a4" {
		t.Errorf("got %v, want [a1 a4]", ids)
	}
}

func TestListUnfinishedJobs_FiltersByTypeAndState(t *testing.T) {
	cat := openTestCatalog(t)
	ctx := context.Background()
	for _, j := range []Job{
		{ID: "reh-1", Type: "rehydrate", State: JobStateRunning, PayloadJSON: "{}"},
		{ID: "reh-2", Type: "rehydrate", State: JobStatePending, PayloadJSON: "{}"},
		{ID: "reh-3", Type: "rehydrate", State: JobStateCompleted, PayloadJSON: "{}"},
		{ID: "arc-1", Type: "archive", State: JobStateRunning, PayloadJSON: "{}"},
	} {
		if err := cat.InsertJob(ctx, j); err != nil {
			t.Fatal(err)
		}
	}
	got, err := cat.ListUnfinishedJobs(ctx, "rehydrate")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, j := range got {
		seen[j.ID] = true
	}
	if len(got) != 2 || !seen["reh-1"] || !seen["reh-2"] {
		t.Errorf("got %v, want reh-1 and reh-2", seen)
	}
}
