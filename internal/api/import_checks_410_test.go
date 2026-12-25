package api

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace/disktest"
	"github.com/dokku/logpond/internal/segments"
)

// badImportIDs410 are segment ids an import must refuse: the ones that
// name a path rather than a file, and the ones that are not plain names.
var badImportIDs410 = []string{
	"x/../../outside",
	"x/../../segments/sealed/segment-202604120000",
	"../x",
	"..",
	".",
	".hidden",
	"-rf",
	"a/b",
	`a\b`,
	"a b",
	"a\nb",
	"a\x1b[2Jb",
	"a\x00b",
	"seg-*",
	"seg-é",
	"seg\u202e",
	strings.Repeat("a", 129),
}

// goodImportIDs410 are ids Logpond writes (windows of every size and
// late seals), and the shapes its own docs and tests use.
var goodImportIDs410 = []string{
	"202604120100", "202604120115", "202604120130", "202604120105",
	"202604120100-late-1", "202604120100-late-12",
	"seg-1", "imported_1", "prod.web.2026-04-12", "A1", "x",
	strings.Repeat("a", 128),
}

func postImport410(t *testing.T, srv *Server, m segments.Manifest, parquet []byte) *httptest.ResponseRecorder {
	t.Helper()
	buf, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	body, ct := buildMultipartBody(t, parquet, buf)
	req := httptest.NewRequest(http.MethodPost, "/api/import", body)
	req.Header.Set("Content-Type", ct)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

// tree410 maps every file and link under dir, but the catalog's, to its
// content.
func tree410(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		if d.IsDir() || strings.HasPrefix(d.Name(), "catalog.db") {
			return nil
		}
		if !d.Type().IsRegular() {
			out[rel] = "(" + d.Type().String() + ")"
			return nil
		}
		b, err := os.ReadFile(p)
		out[rel] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func write410(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// newNested410 is newImportServer with another segment's sealed file in
// the data dir, which no import may touch.
func newNested410(t *testing.T) (*Server, *catalog.Catalog, string) {
	t.Helper()
	srv, cat, dataDir := newImportServer(t)
	write410(t, filepath.Join(dataDir, "segments", "sealed", "segment-202604120000.parquet"), []byte("sealed"))
	return srv, cat, dataDir
}

func noControl410(t *testing.T, what, s string) {
	t.Helper()
	for _, r := range s {
		if (r < 0x20 && r != '\n') || r == 0x7f || r == 0x202e {
			t.Errorf("%s carries %U: %q", what, r, s)
			return
		}
	}
}

// #410: the HTTP route refuses an id that is not a plain file name, and
// writes nothing.
func TestImport410_HTTPRefusesBadIDs(t *testing.T) {
	parquet := parquetBytes("payload")
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	for _, id := range badImportIDs410 {
		srv, cat, dataDir := newNested410(t)
		before := len(tree410(t, dataDir))
		rr := postImport410(t, srv, sampleManifest(id, parquet, start), parquet)
		if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "manifest_invalid") ||
			!strings.Contains(rr.Body.String(), "segment_id") {
			t.Errorf("%q: %d %s", id, rr.Code, rr.Body)
		}
		noControl410(t, "answer", rr.Body.String())
		if rr.Body.Len() > 600 {
			t.Errorf("%q: the answer repeats the whole id: %d bytes", id, rr.Body.Len())
		}
		if segs, err := cat.ListSegments(context.Background()); err != nil || len(segs) != 0 {
			t.Errorf("%q: %d rows, %v", id, len(segs), err)
		}
		if got := tree410(t, dataDir); len(got) != before || got["segments/sealed/segment-202604120000.parquet"] != "sealed" {
			t.Errorf("%q: files %v", id, got)
		}
	}
}

func TestImport410_HTTPAcceptsLogpondIDs(t *testing.T) {
	parquet := parquetBytes("payload")
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	srv, _, dataDir := newImportServer(t)
	for _, id := range goodImportIDs410 {
		if rr := postImport410(t, srv, sampleManifest(id, parquet, start), parquet); rr.Code != http.StatusCreated {
			t.Errorf("%q: %d %s", id, rr.Code, rr.Body)
		}
		if _, err := os.Stat(filepath.Join(dataDir, "rehydrated", "segment-"+id+".parquet")); err != nil {
			t.Errorf("%q: %v", id, err)
		}
	}
}

// drop410 puts a triplet in the watched directory under stem.
func drop410(t *testing.T, dataDir, stem string, m segments.Manifest, parquet []byte) {
	t.Helper()
	buf, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(dataDir, "import", stem)
	write410(t, base+".parquet", parquet)
	write410(t, base+".manifest.json", buf)
	write410(t, base+".ready", nil)
}

func watcher410(cat *catalog.Catalog, dataDir string) *ImportWatcher {
	return NewImportWatcher(ImportWatcherOptions{DataDir: dataDir, Catalog: cat, TTL: time.Hour})
}

// #410: the watched directory refuses the same ids: the triplet goes to
// failed/ with the reason, and nothing is registered or written elsewhere.
func TestImportWatcher410_RefusesBadIDs(t *testing.T) {
	parquet := parquetBytes("payload")
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	for _, id := range badImportIDs410 {
		_, cat, dataDir := newNested410(t)
		drop410(t, dataDir, "one", sampleManifest(id, parquet, start), parquet)
		if err := watcher410(cat, dataDir).Sweep(context.Background()); err != nil {
			t.Fatal(err)
		}
		got := tree410(t, dataDir)
		reason := got["import/failed/one/error.txt"]
		if !strings.Contains(reason, "segment_id") {
			t.Errorf("%q: error.txt %q", id, reason)
		}
		noControl410(t, "error.txt", reason)
		if len(got) != 5 || got["import/failed/one/one.parquet"] != string(parquet) ||
			got["segments/sealed/segment-202604120000.parquet"] != "sealed" {
			t.Errorf("%q: files %v", id, got)
		}
		if segs, err := cat.ListSegments(context.Background()); err != nil || len(segs) != 0 {
			t.Errorf("%q: %d rows, %v", id, len(segs), err)
		}
	}
}

func TestImportWatcher410_AcceptsLogpondIDs(t *testing.T) {
	parquet := parquetBytes("payload")
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	_, cat, dataDir := newImportServer(t)
	for _, id := range goodImportIDs410 {
		drop410(t, dataDir, "segment-"+id, sampleManifest(id, parquet, start), parquet)
	}
	if err := watcher410(cat, dataDir).Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := tree410(t, dataDir)
	for _, id := range goodImportIDs410 {
		if _, err := cat.GetSegment(context.Background(), id); err != nil {
			t.Errorf("%q: %v", id, err)
		}
		if _, ok := got["import/imported/"+id+"/segment-"+id+".ready"]; !ok {
			t.Errorf("%q: no marker in imported/", id)
		}
		if got["rehydrated/segment-"+id+".parquet"] != string(parquet) {
			t.Errorf("%q: not in rehydrated/", id)
		}
	}
	if len(got) != 3*len(goodImportIDs410) {
		t.Errorf("files left over: %v", got)
	}
}

// #410: a part of the triplet that is a symlink, a named pipe or a
// folder is refused; the file a link points to is neither read into the
// catalog nor moved.
func TestImportWatcher410_RefusesNonRegularFiles(t *testing.T) {
	parquet := parquetBytes("payload")
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	for _, part := range []string{".parquet", ".manifest.json", ".ready"} {
		for _, kind := range []string{"symlink", "symlink inside", "fifo", "folder"} {
			if part == ".ready" && kind == "folder" {
				continue // never taken for a marker
			}
			t.Run(part+" "+kind, func(t *testing.T) {
				_, cat, dataDir := newImportServer(t)
				outside := filepath.Join(t.TempDir(), "target")
				drop410(t, dataDir, "one", sampleManifest("one", parquet, start), parquet)
				path := filepath.Join(dataDir, "import", "one"+part)
				if kind == "symlink inside" {
					outside = filepath.Join(dataDir, "import", "target")
				}
				var err error
				switch kind {
				case "fifo":
					_ = os.Remove(path)
					err = syscall.Mkfifo(path, 0o644)
				case "folder":
					_ = os.Remove(path)
					err = os.Mkdir(path, 0o755)
				default:
					if err := os.Rename(path, outside); err != nil {
						t.Fatal(err)
					}
					err = os.Symlink(outside, path)
				}
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- watcher410(cat, dataDir).Sweep(context.Background()) }()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(20 * time.Second):
					t.Fatal("the sweep is stuck")
				}
				if _, err := cat.GetSegment(context.Background(), "one"); err != sql.ErrNoRows {
					t.Errorf("registered: %v", err)
				}
				reason, _ := os.ReadFile(filepath.Join(dataDir, "import", "failed", "one", "error.txt"))
				if !strings.Contains(string(reason), "not a regular file") || !strings.Contains(string(reason), part) {
					t.Errorf("error.txt %q", reason)
				}
				if strings.HasPrefix(kind, "symlink") {
					if _, err := os.Stat(outside); err != nil {
						t.Errorf("the link's target is gone: %v", err)
					}
				}
				if left, _ := filepath.Glob(filepath.Join(dataDir, "import", "one.*")); len(left) != 0 {
					t.Errorf("left in import/: %v", left)
				}
			})
		}
	}
}

// #410: what was checked is what is registered, even when the process
// that dropped the file still has it open, or has another name for it.
func TestImportWatcher410_KeepsCheckedBytes(t *testing.T) {
	parquet := parquetBytes("payload")
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	_, cat, dataDir := newImportServer(t)
	drop410(t, dataDir, "one", sampleManifest("one", parquet, start), parquet)
	src := filepath.Join(dataDir, "import", "one.parquet")
	f, err := os.OpenFile(src, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	other := filepath.Join(t.TempDir(), "other-name")
	if err := os.Link(src, other); err != nil {
		t.Skipf("no hard links here: %v", err)
	}
	if err := watcher410(cat, dataDir).Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("changed"), 4); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("PAR1replacedPAR1"), 0o644); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(context.Background(), "one")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(seg.LocalPath.String); err != nil || string(got) != string(parquet) {
		t.Fatalf("the registered file now holds %q, %v", got, err)
	}
}

// #410: a row an older Logpond registered under an id that names a path
// is evicted without deleting the file at that path, and the segments
// after it are evicted as usual.
func TestEvictor410_LeavesFilesOutsideTheFolders(t *testing.T) {
	cat, exec, dir := newEvictorEnv(t)
	victim := filepath.Join(dir, "outside.parquet")
	write410(t, victim, []byte("mine"))
	write410(t, filepath.Join(dir, "outside.manifest.json"), []byte("mine too"))
	past := time.Now().UTC().Add(-time.Minute)
	if err := cat.InsertSegment(context.Background(), catalog.Segment{
		ID: "x/../../outside", State: catalog.StateRehydrated,
		TimeStart: past.Add(-2 * time.Hour), TimeEnd: past.Add(-time.Hour), RowCount: 1, SizeBytes: 4,
		LocalPath:  sql.NullString{String: victim, Valid: true},
		EvictAfter: sql.NullTime{Time: past, Valid: true}, CreatedAt: past,
	}); err != nil {
		t.Fatal(err)
	}
	ok := insertRehydratedWithEvict(t, cat, dir, "ok-1", past, false)
	// Odd but harmless: its file is its own, inside the folder.
	odd := insertRehydratedWithEvict(t, cat, dir, "odd id", past, false)
	if n, err := NewEvictor(EvictorOptions{Catalog: cat, Executor: exec}).Sweep(context.Background()); err != nil || n != 3 {
		t.Fatalf("evicted %d, %v", n, err)
	}
	for _, p := range []string{victim, filepath.Join(dir, "outside.manifest.json")} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("deleted a file outside the segment folders: %v", err)
		}
	}
	for _, p := range []string{ok, odd} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("%s was not evicted: %v", p, err)
		}
	}
	if seg, err := cat.GetSegment(context.Background(), "x/../../outside"); err != nil || seg.State != catalog.StateLost || seg.LocalPath.Valid {
		t.Errorf("row %+v, %v", seg, err)
	}
}

// #410: a file put in the original's place after the copy was checked is
// neither registered nor deleted.
func TestImportWatcher410_SwapAfterCheck(t *testing.T) {
	parquet := parquetBytes("payload")
	_, cat, dataDir := newImportServer(t)
	drop410(t, dataDir, "one", sampleManifest("one", parquet, time.Now().UTC().Truncate(time.Hour)), parquet)
	src := filepath.Join(dataDir, "import", "one.parquet")
	w := watcher410(cat, dataDir)
	w.staged = func(string) {
		_ = os.Rename(src, src+".old")
		write410(t, src, []byte("PAR1other"))
	}
	if err := w.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := tree410(t, dataDir)
	if got["rehydrated/segment-one.parquet"] != string(parquet) || got["import/one.parquet"] != "PAR1other" {
		t.Fatalf("files %v", got)
	}
	if seg, err := cat.GetSegment(context.Background(), "one"); err != nil || seg.State != catalog.StateRehydrated {
		t.Fatalf("%+v, %v", seg, err)
	}
}

// #410: links in the folders the watcher moves files to do not lead it
// out of import/, while import/ itself may be a link to another disk.
func TestImportWatcher410_Links(t *testing.T) {
	parquet := parquetBytes("payload")
	start := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	outside := t.TempDir()
	write410(t, filepath.Join(outside, "keep"), []byte("keep"))
	link := func(target, name string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, name); err != nil {
			t.Fatal(err)
		}
	}

	_, cat, dataDir := newImportServer(t)
	real := t.TempDir()
	link(real, filepath.Join(dataDir, "import"))
	link(filepath.Join(outside, "keep"), filepath.Join(real, "failed", "bad", "error.txt"))
	link(outside, filepath.Join(real, "failed", "worse"))
	link(outside, filepath.Join(real, "imported"))
	drop410(t, dataDir, "good", sampleManifest("good", parquet, start), parquet)
	drop410(t, dataDir, "bad", sampleManifest("../bad", parquet, start), parquet)
	drop410(t, dataDir, "worse", sampleManifest("../worse", parquet, start), parquet)
	w := watcher410(cat, dataDir)
	// Nothing is taken while imported/ leads out of import/.
	if err := w.Sweep(context.Background()); err == nil || !strings.Contains(err.Error(), `"import/imported"`) {
		t.Fatalf("sweep: %v", err)
	}
	if _, err := os.Stat(filepath.Join(real, "good.ready")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(real, "imported")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := w.Sweep(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := tree410(t, outside); len(got) != 1 || got["keep"] != "keep" {
		t.Errorf("wrote outside import/: %v", got)
	}
	if _, err := cat.GetSegment(context.Background(), "good"); err != nil {
		t.Errorf("good: %v", err)
	}
	got := tree410(t, real)
	// failed/bad and failed/worse are taken, so each has a new name (#411).
	for _, stem := range []string{"bad", "worse"} {
		reasons, _ := filepath.Glob(filepath.Join(real, "failed", stem+"-*", "error.txt"))
		if len(reasons) != 1 {
			t.Errorf("%s: %v", stem, reasons)
			continue
		}
		if b, err := os.ReadFile(reasons[0]); err != nil || !strings.Contains(string(b), "segment_id") {
			t.Errorf("%s: %q, %v", stem, b, err)
		}
	}
	for name := range got {
		if strings.HasPrefix(name, "good") || strings.HasPrefix(name, "bad") {
			t.Errorf("left in import/: %s", name)
		}
	}
}

// #410: markers that would name failed/ itself, or import/, are left
// alone.
func TestImportWatcher410_MarkerNames(t *testing.T) {
	_, cat, dataDir := newImportServer(t)
	for _, name := range []string{".ready", "..ready", "...ready"} {
		write410(t, filepath.Join(dataDir, "import", name), nil)
	}
	if err := watcher410(cat, dataDir).Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := tree410(t, dataDir); len(got) != 3 {
		t.Fatalf("files %v", got)
	}
}

// #410: the copy is admitted against free disk; a triplet that does not
// fit, or whose sweep is cancelled, waits in import/.
func TestImportWatcher410_WaitsForDisk(t *testing.T) {
	parquet := parquetBytes("payload")
	_, cat, dataDir := newImportServer(t)
	drop410(t, dataDir, "one", sampleManifest("one", parquet, time.Now().UTC().Truncate(time.Hour)), parquet)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	w := NewImportWatcher(ImportWatcherOptions{DataDir: dataDir, Catalog: cat, TTL: time.Hour, Disk: mon})
	fs.SetFree(disktest.GiB / 2)
	mon.Sample()
	if err := w.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := tree410(t, dataDir); len(got) != 3 {
		t.Fatalf("on a full disk: %v", got)
	}
	fs.SetFree(50 * disktest.GiB)
	mon.Sample()
	ctx, cancel := context.WithCancel(context.Background())
	w.staged = func(string) { cancel() }
	_ = w.Sweep(ctx)
	if got := tree410(t, dataDir); len(got) != 3 {
		t.Fatalf("after a cancelled sweep: %v", got)
	}
	w.staged = nil
	if err := w.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.GetSegment(context.Background(), "one"); err != nil {
		t.Fatal(err)
	}
}

// #410: Run clears the staging folders a killed process left, and leaves
// an upload's alone.
func TestImportWatcher410_ClearsStages(t *testing.T) {
	_, cat, dataDir := newImportServer(t)
	write410(t, filepath.Join(dataDir, "rehydrated", ".watch-1", "parquet"), []byte("left"))
	write410(t, filepath.Join(dataDir, "rehydrated", ".import-1", "parquet"), []byte("upload"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	watcher410(cat, dataDir).Run(ctx, time.Hour)
	if got := tree410(t, dataDir); len(got) != 1 || got["rehydrated/.import-1/parquet"] != "upload" {
		t.Fatalf("files %v", got)
	}
}

// #410: a time range that covers a row whose id names a path rehydrates
// the other segments.
func TestRehydrate410_RangeSkipsPathIDs(t *testing.T) {
	srv, cat, _ := newImportServer(t)
	srv.logger = slog.New(slog.DiscardHandler)
	at := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	for _, id := range []string{"x/../../outside", "202604120100"} {
		if err := cat.InsertSegment(context.Background(), catalog.Segment{
			ID: id, State: catalog.StateArchived, TimeStart: at, TimeEnd: at.Add(time.Hour), RowCount: 1, SizeBytes: 1,
			S3URL: sql.NullString{String: "s3://b/k", Valid: true}, CreatedAt: at,
		}); err != nil {
			t.Fatal(err)
		}
	}
	segs, err := srv.selectRehydrateCandidates(context.Background(), rehydrateRequest{TimeRange: &timeRangeReq{From: at, To: at.Add(time.Hour)}})
	if err != nil || len(segs) != 1 || segs[0].ID != "202604120100" {
		t.Fatalf("%v, %v", segIDs(segs), err)
	}
}

// #410: one whose file is still there needs no download, so a time range
// lengthens its limit.
func TestRehydrate410_RangeKeepsLocalPathIDs(t *testing.T) {
	be := newRetrieveBackend()
	srv, cat, dir := newRehydrateServer(t, be)
	at := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	soon := time.Now().UTC().Add(time.Minute)
	insert := func(id, path string) {
		t.Helper()
		if err := cat.InsertSegment(context.Background(), catalog.Segment{
			ID: id, State: catalog.StateRehydrated, TimeStart: at, TimeEnd: at.Add(time.Hour), RowCount: 1, SizeBytes: 1, CreatedAt: at,
			LocalPath: sql.NullString{String: path, Valid: true}, EvictAfter: sql.NullTime{Time: soon, Valid: true},
		}); err != nil {
			t.Fatal(err)
		}
	}
	p := filepath.Join(dir, "outside.parquet")
	write410(t, p, []byte("x"))
	insert("x/../../outside", p)
	insert("y/../../gone", filepath.Join(dir, "gone.parquet"))
	rr := postJSON(t, srv, "/api/rehydrate", `{"time_range":{"from":"2026-04-12T00:00:00Z","to":"2026-04-13T00:00:00Z"},"ttl_days":30}`)
	if rr.Code != http.StatusAccepted || strings.Contains(rr.Body.String(), "gone") {
		t.Fatalf("%d %s", rr.Code, rr.Body)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		seg, err := cat.GetSegment(context.Background(), "x/../../outside")
		if err != nil {
			t.Fatal(err)
		}
		if seg.EvictAfter.Time.After(soon.Add(24 * time.Hour)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("limit is still %v", seg.EvictAfter.Time)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
