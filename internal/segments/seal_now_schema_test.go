package segments_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// #143 with #392: a segment sealed on demand is a version 2 segment,
// row and Parquet (#394). When the process stops between that seal's
// rename and its catalog write, recovery marks the row sealed with the
// version the Parquet's columns tell: 2 for this build's file, 1 for a
// version 1 file in its place.
func TestSealNow_SchemaVersionThroughRecovery(t *testing.T) {
	for _, tc := range []struct {
		name string
		want int
	}{{"version 1", segments.SchemaVersion1}, {"version 2", segments.SchemaVersion2}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			clock := &fakeClock{}
			clock.Set(at(14, 30, 0))
			w := windowID(14)
			open := func() (*segments.Manager, *catalog.Catalog, func()) {
				t.Helper()
				cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
				if err != nil {
					t.Fatal(err)
				}
				mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second,
					MemoryLimit: "128MB", Catalog: cat, Now: clock.Now})
				if err != nil {
					t.Fatal(err)
				}
				closed := false
				stop := func() {
					if !closed {
						closed = true
						_ = mgr.Close()
						_ = cat.Close()
					}
				}
				t.Cleanup(stop)
				return mgr, cat, stop
			}

			// The open segment's files, as they are before the seal.
			mgr, _, stop := open()
			flushRaw(t, mgr, clock.Now(), "a-0", "a-1")
			stop()
			activeDir := filepath.Join(dir, "segments", "active")
			saved := map[string][]byte{}
			entries, err := os.ReadDir(activeDir)
			if err != nil || len(entries) == 0 {
				t.Fatalf("active files: %v, %v", entries, err)
			}
			for _, e := range entries {
				b, err := os.ReadFile(filepath.Join(activeDir, e.Name()))
				if err != nil {
					t.Fatal(err)
				}
				saved[e.Name()] = b
			}

			mgr, cat, stop := open()
			if _, err := mgr.Recover(ctx); err != nil {
				t.Fatal(err)
			}
			startSealLoop(t, mgr)
			res := sealNow(t, mgr)
			if len(res) != 1 || res[0].ID != w || res[0].Status != segments.SealStatusSealed {
				t.Fatalf("SealNow = %+v, want %s sealed", res, w)
			}
			row, err := cat.GetSegment(ctx, w)
			if err != nil || row.State != catalog.StateSealed || row.Schema() != segments.SchemaVersion2 {
				t.Fatalf("row sealed on demand: state %s schema %v, %v", row.State, row.SchemaVersion, err)
			}
			parquet := row.LocalPath.String
			if v, err := segments.ParquetSchemaVersion(parquet); err != nil || v != segments.SchemaVersion2 {
				t.Fatalf("Parquet sealed on demand: version %d, %v", v, err)
			}

			// The stop between the rename and the catalog write: the
			// Parquet is placed, the row is still active and the
			// segment's files are still there.
			if _, err := cat.DB().ExecContext(ctx, `UPDATE segments SET state = ?, local_path = NULL, parquet_sha256 = NULL, sealed_at = NULL, schema_version = NULL WHERE id = ?`,
				catalog.StateActive, w); err != nil {
				t.Fatal(err)
			}
			stop()
			for name, b := range saved {
				if err := os.WriteFile(filepath.Join(activeDir, name), b, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if tc.want == segments.SchemaVersion1 {
				// The same rows as an older build sealed them: these
				// are whole-line rows, so rest is the line.
				db, err := sql.Open("duckdb", "")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err := db.ExecContext(ctx, `COPY (SELECT "timestamp", service, level, message, host, source, attributes, rest AS raw FROM read_parquet('`+parquet+`')) TO '`+parquet+`.v1' (FORMAT parquet)`); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(parquet+".v1", parquet); err != nil {
					t.Fatal(err)
				}
			}
			mgr, cat, _ = open()
			if _, err := mgr.Recover(ctx); err != nil {
				t.Fatal(err)
			}
			row, err = cat.GetSegment(ctx, w)
			if err != nil || row.State != catalog.StateSealed || row.RowCount != 2 || row.Schema() != tc.want {
				t.Fatalf("recovered row: state %s rows %d schema %d, %v; want sealed, 2 rows, schema %d", row.State, row.RowCount, row.Schema(), err, tc.want)
			}
		})
	}
}
