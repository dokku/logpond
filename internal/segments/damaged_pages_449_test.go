package segments_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// damageLast449 overwrites the pages of a column in the last row group of
// the Parquet at path; the footer stays as it is.
func damageLast449(t *testing.T, path, column string) {
	t.Helper()
	db, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var from, size int64
	q := "SELECT coalesce(dictionary_page_offset, data_page_offset), total_compressed_size FROM parquet_metadata('" + path + "') WHERE path_in_schema = ? ORDER BY row_group_id DESC LIMIT 1"
	if err := db.DB().QueryRow(q, column).Scan(&from, &size); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	junk := make([]byte, size)
	for i := range junk {
		junk[i] = 0xff
	}
	if _, err := f.WriteAt(junk, from); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// #449: the check of a sealed Parquet reads the pages of the columns it
// tells about, whatever the footer's statistics say. DuckDB 1.5 answers
// count, min and max from the statistics, so a damaged file passed.
func TestInspect_ReadsThePages(t *testing.T) {
	mgr, _, dir := newBoundManager(t, 200_000_000, 2)
	path := writeSealed(t, dir, "202605121300", 3*2048)
	db, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for _, times := range []string{`"timestamp"`, "TIMESTAMPTZ '2026-05-12 13:30:00+00'"} {
		for _, column := range []string{"", "timestamp", "source"} {
			t.Run(times+" "+column, func(t *testing.T) {
				p := filepath.Join(t.TempDir(), "p.parquet")
				if _, err := db.DB().Exec(fmt.Sprintf(`COPY (SELECT * REPLACE (%s AS "timestamp") FROM read_parquet('%s')) TO '%s' (FORMAT parquet, ROW_GROUP_SIZE 2048)`, times, path, p)); err != nil {
					t.Fatal(err)
				}
				if column != "" {
					damageLast449(t, p, column)
				}
				for _, c := range []segments.InspectCaller{segments.InspectAtStartup, segments.InspectInQueue} {
					rows, err := segments.InspectParquet(context.Background(), mgr, p, c)
					if column == "" {
						if err != nil || rows != 3*2048 {
							t.Errorf("%d rows, %v; want %d", rows, err, 3*2048)
						}
					} else if err == nil {
						t.Errorf("damaged %s pages passed the check", column)
					}
				}
			})
		}
	}
}

// A window's leftover files are the only good copy when its Parquet is
// damaged: the copy check keeps them.
func TestCopyCheck_DamagedParquetKeepsTheFiles(t *testing.T) {
	for _, column := range []string{"timestamp", "source"} {
		t.Run(column, func(t *testing.T) {
			ctx := context.Background()
			clock := &fakeClock{}
			clock.Set(time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC))
			mgr, cat, dir := newTestManager(t, clock)
			id := "202605121300"
			parquet := writeSealed(t, dir, id, 100)
			active := filepath.Join(dir, "segments", "active", id+".duckdb")
			if err := os.MkdirAll(filepath.Dir(active), 0o755); err != nil {
				t.Fatal(err)
			}
			c, err := duckdb.Open(ctx, active, "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.DB().ExecContext(ctx, "INSERT INTO a.main.events BY NAME SELECT * EXCLUDE (raw), raw AS rest FROM read_parquet('"+parquet+"')"); err != nil {
				t.Fatal(err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if err := cat.InsertSegment(ctx, catalog.Segment{
				ID: id, State: catalog.StateSealed, RowCount: 100, SchemaVersion: sql.NullInt64{Int64: 1, Valid: true},
				TimeStart: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC), TimeEnd: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
				LocalPath: sql.NullString{String: parquet, Valid: true},
			}); err != nil {
				t.Fatal(err)
			}
			damageLast449(t, parquet, column)

			if _, err := segments.RecoverAll(ctx, mgr); err != nil {
				t.Fatal(err)
			}
			for _, p := range []string{active, filepath.Join(dir, "orphans", id+".duckdb")} {
				if st, err := os.Stat(p); err == nil && st.Size() > 0 {
					return
				}
			}
			t.Error("the open files are gone, and the Parquet they were compared with is damaged")
		})
	}
}
