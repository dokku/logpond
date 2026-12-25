package segments

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// fakeImports is a catalog whose insert reports err after it has, or has
// not, committed.
type fakeImports struct {
	row            *catalog.Segment
	commits        bool
	insertErr, get error
	inserted       bool
	until          [2]time.Time // each call's deadline
}

func (f *fakeImports) InsertImportedSegment(ctx context.Context, s catalog.ImportedSegment) error {
	f.inserted = true
	f.until[0], _ = ctx.Deadline()
	if f.commits {
		f.row = &catalog.Segment{ID: s.ID, State: catalog.StateRehydrated,
			LocalPath:     sql.NullString{String: s.LocalPath, Valid: true},
			ParquetSHA256: sql.NullString{String: s.ParquetSHA256, Valid: true}}
		if s.EvictAfter != nil {
			f.row.EvictAfter = sql.NullTime{Time: *s.EvictAfter, Valid: true}
		}
	}
	return f.insertErr
}

func (f *fakeImports) GetSegment(ctx context.Context, _ string) (catalog.Segment, error) {
	f.until[1], _ = ctx.Deadline()
	if f.get != nil {
		return catalog.Segment{}, f.get
	}
	if f.row == nil {
		return catalog.Segment{}, sql.ErrNoRows
	}
	return *f.row, nil
}

func TestRegisterImport(t *testing.T) {
	boom := errors.New("boom")
	evict := time.Now().UTC()
	for name, c := range map[string]struct {
		cat       fakeImports
		cancelled bool
		wantErr   bool
		wantFiles bool
	}{
		"inserted":                  {cat: fakeImports{commits: true}, wantFiles: true},
		"committed with an error":   {cat: fakeImports{commits: true, insertErr: context.Canceled}, wantFiles: true},
		"not committed":             {cat: fakeImports{insertErr: boom}, wantErr: true},
		"cannot tell":               {cat: fakeImports{insertErr: boom, get: boom}, wantErr: true, wantFiles: true},
		"cancelled before":          {cat: fakeImports{commits: true}, cancelled: true, wantErr: true},
		"another import has the id": {cat: fakeImports{insertErr: boom, row: &catalog.Segment{State: catalog.StateRehydrated, LocalPath: sql.NullString{String: "x", Valid: true}}}, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			p, m := filepath.Join(dir, "p"), filepath.Join(dir, "m")
			for _, f := range []string{p, m} {
				if err := os.WriteFile(f, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if c.cancelled {
				cancel()
			}
			err := RegisterImport(ctx, &c.cat, catalog.ImportedSegment{ID: "one", LocalPath: p, ParquetSHA256: "ab", EvictAfter: &evict}, m)
			if (err != nil) != c.wantErr {
				t.Errorf("err %v", err)
			}
			_, perr := os.Stat(p)
			_, merr := os.Stat(m)
			if (perr == nil) != c.wantFiles || (merr == nil) != c.wantFiles {
				t.Errorf("files %v, %v", perr, merr)
			}
			if u := c.cat.until; !u[1].IsZero() && !u[0].Equal(u[1]) {
				t.Errorf("the read back has its own limit: %v, %v", u[0], u[1])
			}
			if c.cancelled && c.cat.inserted {
				t.Error("inserted after the cancel")
			}
		})
	}
}

// The largest manifest Logpond can expect to write is far below the
// limit it reads.
func TestReadManifestFile_Limit(t *testing.T) {
	at := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	names := make([]string, 10_000)
	for i := range names {
		names[i] = "a123456789012345678901234567890123456789012345678901234567890123"
	}
	m := Manifest{ManifestVersion: 1, SchemaVersion: 1, SegmentID: "one", TimeStart: at, TimeEnd: at, WindowStart: at, WindowEnd: at,
		SourceNames: names, ParquetFilename: "segment-one.parquet", ParquetSHA256: "ab"}
	path := filepath.Join(t.TempDir(), "m.json")
	if err := WriteManifestFile(m, path); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadManifestFile(path); err != nil {
		t.Errorf("10,000 sources: %v", err)
	}
	m.SourceNames = append(names, names...)
	if err := WriteManifestFile(m, path); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadManifestFile(path); !errors.Is(err, ErrManifestTooLarge) {
		t.Errorf("20,000 sources: %v", err)
	}
}
