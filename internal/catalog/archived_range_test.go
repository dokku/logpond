package catalog

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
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

// #81: migration 2 adds idx_segments_state_time_end on a fresh catalog
// and on one created at the previous migration level.
func TestStateTimeEndIndex_FreshAndUpgradedCatalogs(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	ref := sql.NullString{String: "s3://b/k", Valid: true}
	local := sql.NullString{String: "/data/x.parquet", Valid: true}

	fresh := openTestCatalog(t)

	upgradedPath := filepath.Join(t.TempDir(), "catalog.db")
	v1, err := Open(ctx, upgradedPath, CoreMigrations()[:1])
	if err != nil {
		t.Fatalf("open at v1: %v", err)
	}
	if hasIndex(t, v1, "idx_segments_state_time_end") {
		t.Fatal("v1 catalog already has the index")
	}
	for _, cat := range []*Catalog{fresh, v1} {
		for i, s := range []Segment{
			{ID: "b0", State: StateArchived, S3URL: ref},
			{ID: "b1", State: StateArchived, S3URL: ref, LocalPath: local},
			{ID: "b2", State: StateSealed, LocalPath: local},
			{ID: "b3", State: StateArchived, S3URL: ref},
		} {
			s.TimeStart = base.Add(time.Duration(i) * time.Hour)
			s.TimeEnd = s.TimeStart.Add(59 * time.Minute)
			if cat == v1 {
				// A v1 catalog has no window columns (#231): insert
				// with the column list of that time.
				if _, err := cat.DB().ExecContext(ctx, `INSERT INTO segments(id, state, time_start, time_end, row_count, size_bytes, local_path, s3_url, created_at)
                    VALUES(?, ?, ?, ?, 0, 0, ?, ?, ?)`, s.ID, s.State, s.TimeStart, s.TimeEnd, s.LocalPath, s.S3URL, s.TimeStart); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err := cat.InsertSegment(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := v1.Close(); err != nil {
		t.Fatal(err)
	}
	upgraded, err := Open(ctx, upgradedPath, nil)
	if err != nil {
		t.Fatalf("reopen with core migrations: %v", err)
	}
	t.Cleanup(func() { _ = upgraded.Close() })

	for name, cat := range map[string]*Catalog{"fresh": fresh, "upgraded": upgraded} {
		applied, err := cat.AppliedMigrations(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(applied, coreVersions()) {
			t.Errorf("%s: applied %v, want %v", name, applied, coreVersions())
		}
		if !hasIndex(t, cat, "idx_segments_state_time_end") {
			t.Errorf("%s: idx_segments_state_time_end missing", name)
		}
		got, err := cat.ArchivedOnlyInRange(ctx, base, base.Add(4*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, s := range got {
			ids = append(ids, s.ID)
		}
		if !reflect.DeepEqual(ids, []string{"b0", "b3"}) {
			t.Errorf("%s: got %v, want [b0 b3]", name, ids)
		}
	}
}

// The range check seeks the (state, time_end) index rather than walking
// every archived segment through idx_segments_state.
func TestArchivedOnlyInRange_PlanUsesStateTimeEndIndex(t *testing.T) {
	cat := openTestCatalog(t)
	now := time.Now().UTC()
	rows, err := cat.db.QueryContext(context.Background(), `EXPLAIN QUERY PLAN `+archivedOnlyInRangeQuery, now, now.Add(-time.Hour), StateArchived)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(plan, "; ")
	if !strings.Contains(joined, "USING INDEX idx_segments_state_time_end (state=? AND time_end>?)") {
		t.Errorf("plan %q does not seek idx_segments_state_time_end", joined)
	}
}

func hasIndex(t *testing.T, cat *Catalog, name string) bool {
	t.Helper()
	var n int
	if err := cat.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, name).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}
