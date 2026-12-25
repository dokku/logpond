package segments

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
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
	if f.until[1].IsZero() {
		f.until[1], _ = ctx.Deadline()
	}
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
			// The read back has time left when the insert has used all of
			// its own (#411).
			if u := c.cat.until; !u[1].IsZero() && u[1].Sub(u[0]) < (registerTimeout-insertTimeout)/2 {
				t.Errorf("the insert's limit %v, the read back's %v", u[0], u[1])
			}
			if c.cancelled && c.cat.inserted {
				t.Error("inserted after the cancel")
			}
		})
	}
}

// slowImports is a catalog that is stuck until it is freed: every call
// waits for its context's end.
type slowImports struct {
	mu    sync.Mutex
	free  bool
	row   *catalog.Segment
	gets  int
	names []catalog.Segment
}

func (s *slowImports) InsertImportedSegment(ctx context.Context, _ catalog.ImportedSegment) error {
	<-ctx.Done()
	return ctx.Err()
}

func (s *slowImports) GetSegment(ctx context.Context, _ string) (catalog.Segment, error) {
	s.mu.Lock()
	free, row := s.free, s.row
	s.gets++
	s.mu.Unlock()
	if !free {
		<-ctx.Done()
		return catalog.Segment{}, ctx.Err()
	}
	if row == nil {
		return catalog.Segment{}, sql.ErrNoRows
	}
	return *row, nil
}

func (s *slowImports) SegmentsNamed(context.Context, string, string) ([]catalog.Segment, error) {
	return s.names, nil
}

func shortImportTimes(t *testing.T) {
	t.Helper()
	old := [4]time.Duration{registerTimeout, insertTimeout, settleWait, settleWaitMax}
	registerTimeout, insertTimeout, settleWait, settleWaitMax = 150*time.Millisecond, 100*time.Millisecond, 10*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { registerTimeout, insertTimeout, settleWait, settleWaitMax = old[0], old[1], old[2], old[3] })
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal(what)
		}
	}
}

// #411: a catalog that is stuck through the insert is asked again within
// the same limit, and one that is stuck through that too leaves files
// that go once it answers, unless a row names them.
func TestPlaceImport_StuckCatalog(t *testing.T) {
	for _, registered := range []bool{false, true} {
		t.Run(map[bool]string{true: "a row in the end", false: "no row"}[registered], func(t *testing.T) {
			shortImportTimes(t)
			dir := t.TempDir()
			staged := stagedImport(t, dir, "payload")
			final := LocalFilesIn(dir, "one")
			cat := &slowImports{}
			start := time.Now()
			err := PlaceImport(context.Background(), cat, ImportPlacement{Dir: dir, Staged: staged, Segment: catalog.ImportedSegment{ID: "one", ParquetSHA256: "ab"}})
			if !errors.Is(err, ErrImportRetry) || cat.gets != 1 {
				t.Fatalf("%v after %d reads", err, cat.gets)
			}
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("took %v", took)
			}
			for _, p := range final.Paths() {
				if _, err := os.Stat(p); err != nil {
					t.Errorf("gone before the catalog answered: %v", err)
				}
			}
			cat.mu.Lock()
			cat.free, cat.gets = true, 0
			if registered {
				cat.row = &catalog.Segment{ID: "one", State: catalog.StateRehydrated, LocalPath: sql.NullString{String: final.Parquet, Valid: true}}
			}
			cat.mu.Unlock()
			eventually(t, "the catalog was not asked again", func() bool {
				cat.mu.Lock()
				defer cat.mu.Unlock()
				return cat.gets > 0
			})
			if registered {
				time.Sleep(50 * time.Millisecond)
			} else {
				eventually(t, "the files were left", func() bool {
					_, perr := os.Stat(final.Parquet)
					_, merr := os.Stat(final.Manifest)
					return os.IsNotExist(perr) && os.IsNotExist(merr)
				})
			}
			// The locks are free once it is done.
			unlock, err := lockImport(context.Background(), "one", false)
			if err != nil {
				t.Fatal(err)
			}
			unlock()
			if _, err := os.Stat(final.Parquet); (err == nil) != registered {
				t.Errorf("the Parquet: %v", err)
			}
		})
	}
}

func stagedImport(t *testing.T, dir, body string) LocalFiles {
	t.Helper()
	stage, err := os.MkdirTemp(dir, ".import-")
	if err != nil {
		t.Fatal(err)
	}
	f := LocalFiles{Parquet: filepath.Join(stage, "parquet"), Manifest: filepath.Join(stage, "manifest.json")}
	for _, p := range f.Paths() {
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// #411: on a disk that ignores case, any row whose id differs only in
// that keeps its name; on another it does not matter.
func TestCheckNameFree(t *testing.T) {
	path := filepath.Join(t.TempDir(), "segment-prod-1.parquet")
	cat := &slowImports{names: []catalog.Segment{{ID: "Prod-1", State: catalog.StateLost}}}
	if err := checkNameFree(context.Background(), cat, "prod-1", path, true); !errors.Is(err, ErrImportConflict) || errors.Is(err, ErrImportExists) {
		t.Errorf("the disk ignores case: %v", err)
	}
	if err := checkNameFree(context.Background(), cat, "prod-1", path, false); err != nil {
		t.Errorf("the disk does not ignore case: %v", err)
	}
	cat.names[0].ID = "prod-1"
	if err := checkNameFree(context.Background(), cat, "prod-1", path, false); !errors.Is(err, ErrImportExists) {
		t.Errorf("the same id: %v", err)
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
