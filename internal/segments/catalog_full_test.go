package segments_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/segments"
)

// #144: MarkSegmentSealed failing on a real full catalog (SQLITE_FULL
// from PRAGMA max_page_count) rolls the Parquet back, leaves the row
// active, and the next pass seals once after the limit is raised.
func TestSeal_FullCatalogRollsBack(t *testing.T) {
	ctx := context.Background()
	e := newDiskEnv(t, 10*gib)
	e.flush13(t, "a", 10)
	var mu sync.Mutex
	var markErr error
	segments.SetDiskHooks(e.mgr, segments.DiskHooks{MarkSealed: func(id string, err error) error {
		mu.Lock()
		defer mu.Unlock()
		if markErr == nil {
			markErr = err
		}
		return err
	}})

	db := e.cat.DB()
	if _, err := db.ExecContext(ctx, "CREATE TABLE filler (x BLOB)"); err != nil {
		t.Fatal(err)
	}
	var pages int64
	if err := db.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf("PRAGMA max_page_count = %d", pages)); err != nil {
		t.Fatal(err)
	}
	// Fill every free page, then the segments table's own page with
	// inert rows, so the seal's update, which makes its row longer,
	// needs a page the catalog cannot have.
	for _, size := range []int{4096, 512, 64} {
		for {
			if _, err := db.ExecContext(ctx, "INSERT INTO filler VALUES (randomblob(?))", size); err != nil {
				if !diskspace.IsFull(err) {
					t.Fatalf("filling the catalog: %v", err)
				}
				break
			}
		}
	}
	// The inert rows leave out the window columns (#231), so each is
	// small enough to leave the page too little room for the seal.
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; ; i++ {
		_, err := db.ExecContext(ctx, `INSERT INTO segments(id, state, time_start, time_end, row_count, size_bytes, created_at) VALUES(?, ?, ?, ?, 0, 0, ?)`,
			fmt.Sprintf("2026010100%04d", i), catalog.StateLost, start, start, start)
		if err != nil {
			if !diskspace.IsFull(err) {
				t.Fatalf("filling the segments table: %v", err)
			}
			break
		}
	}

	e.clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
	if _, err := e.mgr.SealOnce(ctx); err == nil {
		t.Fatal("seal succeeded on a full catalog")
	}
	mu.Lock()
	if markErr == nil || !diskspace.IsFull(markErr) {
		t.Fatalf("MarkSegmentSealed error %v, want a full catalog", markErr)
	}
	mu.Unlock()
	if _, err := os.Stat(parquet13(e.dir)); !os.IsNotExist(err) {
		t.Fatalf("Parquet left after the rollback: %v", err)
	}
	row, err := e.cat.GetSegment(ctx, w13)
	if err != nil || row.State != catalog.StateActive {
		t.Fatalf("row %+v %v", row.State, err)
	}
	if st := segments.StateOf(e.mgr); fmt.Sprint(st.Active) != "["+w13+"]" {
		t.Fatalf("state %+v", st)
	}

	if _, err := db.ExecContext(ctx, "PRAGMA max_page_count = 1073741823"); err != nil {
		t.Fatal(err)
	}
	e.mgr.Kick()
	if sealed, err := e.mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("retry: %v %v", sealed, err)
	}
	if n := parquetCount(t, parquet13(e.dir)); n != 10 {
		t.Fatalf("Parquet has %d rows, want 10", n)
	}
	row, _ = e.cat.GetSegment(ctx, w13)
	if row.State != catalog.StateSealed {
		t.Fatalf("row %s after the retry", row.State)
	}
}
