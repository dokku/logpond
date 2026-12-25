package api

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
)

// import411 imports m by one of the two routes and returns "" when it
// was stored, or the reason it was not.
func import411(t *testing.T, route string, srv *Server, cat *catalog.Catalog, dataDir string, m segments.Manifest, parquet []byte) string {
	t.Helper()
	if route == "http" {
		rr := postImport410(t, srv, m, parquet)
		if rr.Code == http.StatusCreated {
			return ""
		}
		return http.StatusText(rr.Code) + ": " + rr.Body.String()
	}
	drop410(t, dataDir, "drop", m, parquet)
	sweep410(t, watcher410(cat, dataDir))
	reason, err := os.ReadFile(filepath.Join(dataDir, "import", "failed", "drop", "error.txt"))
	if err != nil {
		return ""
	}
	return string(reason)
}

// #411: files that a stop before the insert left in rehydrated/ do not
// block the retry, and a file that is not such a leftover is kept.
func TestImport411_Leftovers(t *testing.T) {
	parquet, other := parquetBytes("payload"), parquetBytes("other")
	m := sampleManifest("one", parquet, start410)
	mine, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	foreign, _ := sampleManifest("two", parquet, start410).Encode()
	for name, c := range map[string]struct {
		parquet, manifest []byte
		prepare           func(t *testing.T, p, m string)
		refused           string
	}{
		"nothing":                       {},
		"both files":                    {parquet: parquet, manifest: mine},
		"the Parquet alone":             {parquet: parquet},
		"the manifest alone":            {manifest: mine},
		"the Parquet, another manifest": {parquet: parquet, manifest: foreign},
		"another Parquet":               {parquet: other, manifest: mine, refused: "holds something else"},
		"another manifest alone":        {manifest: foreign, refused: "not this segment's manifest"},
		"a folder": {refused: "not a regular file", prepare: func(t *testing.T, p, _ string) {
			write410(t, filepath.Join(p, "keep"), []byte("keep"))
		}},
		"a link": {refused: "not a regular file", prepare: func(t *testing.T, p, _ string) {
			write410(t, p+".target", other)
			if err := os.Symlink(p+".target", p); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		for _, route := range []string{"http", "watch"} {
			t.Run(name+" "+route, func(t *testing.T) {
				srv, cat, dataDir := newImportServer(t)
				dir := filepath.Join(dataDir, "rehydrated")
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				files := segments.LocalFilesIn(dir, "one")
				if c.parquet != nil {
					write410(t, files.Parquet, c.parquet)
				}
				if c.manifest != nil {
					write410(t, files.Manifest, c.manifest)
				}
				if c.prepare != nil {
					c.prepare(t, files.Parquet, files.Manifest)
				}
				before := tree410(t, dir)
				said := import411(t, route, srv, cat, dataDir, m, parquet)
				if c.refused != "" {
					if !strings.Contains(said, c.refused) || !strings.Contains(said, "already exists") {
						t.Errorf("said %q", said)
					}
					if after := tree410(t, dir); !equal411(before, after) {
						t.Errorf("rehydrated/ was changed: %v, now %v", before, after)
					}
					if _, err := cat.GetSegment(context.Background(), "one"); err == nil {
						t.Error("it was registered")
					}
					return
				}
				if said != "" {
					t.Fatal(said)
				}
				seg, err := cat.GetSegment(context.Background(), "one")
				if err != nil {
					t.Fatal(err)
				}
				got, _ := os.ReadFile(seg.LocalPath.String)
				sm, merr := segments.ReadManifestFile(files.Manifest)
				if string(got) != string(parquet) || merr != nil || sm.SegmentID != "one" {
					t.Errorf("stored %q, manifest %+v %v", got, sm, merr)
				}
			})
		}
	}
}

func equal411(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// #411: ids that differ only in case are two segments on a disk that
// tells their files apart. On one that does not, the first keeps its
// file, imported one after the other or at once.
func TestImport411_IDsDifferingInCase(t *testing.T) {
	ctx := context.Background()
	for _, how := range []string{"in turn", "at once", "first evicted"} {
		t.Run(how, func(t *testing.T) {
			srv, cat, dataDir := newImportServer(t)
			probe := filepath.Join(dataDir, "probe")
			write410(t, probe, nil)
			_, err := os.Stat(filepath.Join(dataDir, "PROBE"))
			folds := err == nil
			ids := []string{"Prod-1", "prod-1"}
			said := make([]string, 2)
			var wg sync.WaitGroup
			for i, id := range ids {
				p := parquetBytes("payload of " + id)
				run := func() {
					if rr := postImport410(t, srv, sampleManifest(id, p, start410), p); rr.Code != http.StatusCreated {
						said[i] = rr.Body.String()
					}
				}
				if how == "at once" {
					wg.Add(1)
					go func() { defer wg.Done(); run() }()
					continue
				}
				run()
				if how == "first evicted" && i == 0 {
					seg, _ := cat.GetSegment(ctx, id)
					if err := segments.LocalFilesOf(seg).Remove(); err != nil {
						t.Fatal(err)
					}
					if err := cat.ClearLocalFile(ctx, id, catalog.StateLost); err != nil {
						t.Fatal(err)
					}
				}
			}
			wg.Wait()
			stored := 0
			for i, id := range ids {
				seg, err := cat.GetSegment(ctx, id)
				if (err == nil) != (said[i] == "") {
					t.Errorf("%s: said %q, row %v", id, said[i], err)
				}
				if err != nil {
					if !folds || !strings.Contains(said[i], "already exists") || !strings.Contains(said[i], "upper and lower case") {
						t.Errorf("%s: %q", id, said[i])
					}
					continue
				}
				stored++
				if how == "first evicted" && i == 0 {
					continue
				}
				if b, err := os.ReadFile(seg.LocalPath.String); err != nil || string(b) != string(parquetBytes("payload of "+id)) {
					t.Errorf("%s has the file %q, %v", id, b, err)
				}
			}
			if want := map[bool]int{true: 1, false: 2}[folds]; stored != want {
				t.Errorf("%d stored, want %d (the disk ignores case: %v)", stored, want, folds)
			}
		})
	}
}

// #411: a file another segment's row names is not taken for a leftover,
// though it has the content of the import.
func TestImport411_FileOfAnotherRow(t *testing.T) {
	ctx := context.Background()
	srv, cat, dataDir := newImportServer(t)
	parquet := parquetBytes("payload")
	file := segments.LocalFilesIn(filepath.Join(dataDir, "rehydrated"), "one").Parquet
	write410(t, file, parquet)
	if err := cat.InsertImportedSegment(ctx, catalog.ImportedSegment{ID: "x/../../rehydrated/segment-one", TimeStart: start410, TimeEnd: start410, LocalPath: file}); err != nil {
		t.Fatal(err)
	}
	rr := postImport410(t, srv, sampleManifest("one", parquet, start410), parquet)
	if rr.Code != http.StatusConflict || !strings.Contains(rr.Body.String(), "belongs to segment") {
		t.Errorf("%d %s", rr.Code, rr.Body.String())
	}
}

// #411: every refusal gets a folder of its own in failed/, so none
// replaces another's files or its reason.
func TestImportWatcher411_FailedFolders(t *testing.T) {
	_, cat, dataDir := newImportServer(t)
	at := time.Date(2026, 12, 25, 13, 30, 0, 0, time.UTC)
	failedNow = func() time.Time { return at }
	t.Cleanup(func() { failedNow = time.Now })
	failed := filepath.Join(dataDir, "import", "failed")
	// Whoever can write to import/ can make a folder that is in the way.
	write410(t, filepath.Join(failed, "taken", "taken.ready", "keep"), []byte("keep"))
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(failed, "linked")); err != nil {
		t.Fatal(err)
	}
	write410(t, filepath.Join(failed, "file"), []byte("file"))
	long := strings.Repeat("é", 120)
	w := watcher410(cat, dataDir)
	refuse := func(stem, body string, sweeps int) {
		p := parquetBytes(body)
		m := sampleManifest("one", p, start410)
		m.ParquetSHA256 = strings.Repeat("0", 64)
		drop410(t, dataDir, stem, m, p)
		for range sweeps {
			sweep410(t, w)
		}
	}
	for _, body := range []string{"first", "second", "third"} {
		refuse("one", body, 2)
		refuse(long, body, 1)
	}
	for _, stem := range []string{"taken", "linked", "file"} {
		refuse(stem, "first", 3)
	}
	const now = "-20261225T133000Z"
	cut := strings.Repeat("é", (255-len(now))/2)
	for dir, body := range map[string]string{
		"one": "first", "one" + now: "second", "one" + now + "-2": "third",
		"taken" + now: "first", "linked" + now: "first", "file" + now: "first",
		long: "first", cut + now: "second", strings.Repeat("é", (255-len(now)-2)/2) + now + "-2": "third",
	} {
		stem := "one"
		if name := strings.TrimSuffix(dir, now); name == "taken" || name == "linked" || name == "file" {
			stem = name
		} else if strings.HasPrefix(dir, "é") {
			stem = long
		}
		b, err := os.ReadFile(filepath.Join(failed, dir, stem+".parquet"))
		if err != nil || string(b) != string(parquetBytes(body)) {
			t.Errorf("%s: %q, %v", dir, b, err)
		}
		for _, name := range []string{stem + ".ready", stem + ".manifest.json"} {
			if _, err := os.Stat(filepath.Join(failed, dir, name)); err != nil {
				t.Error(err)
			}
		}
		if reason, err := os.ReadFile(filepath.Join(failed, dir, "error.txt")); err != nil || !strings.Contains(string(reason), "sha mismatch") {
			t.Errorf("%s: %q, %v", dir, reason, err)
		}
	}
	if all, _ := os.ReadDir(failed); len(all) != 12 {
		t.Errorf("%d folders: %v", len(all), all)
	}
	if b, err := os.ReadFile(filepath.Join(failed, "taken", "taken.ready", "keep")); err != nil || string(b) != "keep" {
		t.Errorf("%q, %v", b, err)
	}
	if got := tree410(t, outside); len(got) != 0 {
		t.Errorf("written outside import/: %v", got)
	}
}

// #411: a triplet whose segment something else holds stays for a later
// sweep, unread, and the others are imported meanwhile.
func TestImportWatcher411_BusySegment(t *testing.T) {
	ctx := context.Background()
	parquet := parquetBytes("payload")
	for _, how := range []string{"stored before", "new"} {
		t.Run(how, func(t *testing.T) {
			srv, cat, dataDir := newImportServer(t)
			m := sampleManifest("busy", parquet, start410)
			if how == "stored before" {
				if rr := postImport410(t, srv, m, parquet); rr.Code != http.StatusCreated {
					t.Fatal(rr.Body.String())
				}
			}
			unlock, err := segmentlock.Lock(ctx, "busy")
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			drop410(t, dataDir, "busy", m, parquet)
			for _, id := range []string{"a", "b", "c"} {
				drop410(t, dataDir, id, sampleManifest(id, parquet, start410), parquet)
			}
			w := watcher410(cat, dataDir)
			w.recovering = func(string) { t.Error("the dropped Parquet was read while the segment was busy") }
			for range 2 {
				short, cancel := context.WithTimeout(ctx, 10*time.Second)
				err := w.Sweep(short)
				cancel()
				if err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range []string{"a", "b", "c"} {
				if _, err := cat.GetSegment(ctx, id); err != nil {
					t.Errorf("%s: %v", id, err)
				}
			}
			if left, _ := filepath.Glob(filepath.Join(dataDir, "import", "busy.*")); len(left) != 3 {
				t.Errorf("in import/: %v", left)
			}
			unlock()
			w.recovering = nil
			sweep410(t, w)
			if _, err := os.Stat(filepath.Join(dataDir, "import", "imported", "busy", "busy.ready")); err != nil {
				t.Error(err)
			}
		})
	}
}

// #411: an import that waits for its id does not hold up another's.
func TestImport411_OtherIDsDoNotWait(t *testing.T) {
	srv, _, _ := newImportServer(t)
	parquet := parquetBytes("payload")
	unlock, err := segmentlock.Lock(context.Background(), "one")
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan int, 1)
	go func() { waiting <- postImport410(t, srv, sampleManifest("one", parquet, start410), parquet).Code }()
	if rr := postImport410(t, srv, sampleManifest("two", parquet, start410), parquet); rr.Code != http.StatusCreated {
		t.Errorf("two: %d %s", rr.Code, rr.Body.String())
	}
	select {
	case code := <-waiting:
		t.Errorf("one did not wait: %d", code)
	case <-time.After(200 * time.Millisecond):
	}
	unlock()
	if code := <-waiting; code != http.StatusCreated {
		t.Errorf("one: %d", code)
	}
}

// #411: when the catalog cannot tell what became of the row, the triplet
// stays in import/ and the next sweep that can tell finishes it.
func TestImportWatcher411_CatalogCannotTell(t *testing.T) {
	ctx := context.Background()
	parquet := parquetBytes("payload")
	_, cat, dataDir := newImportServer(t)
	drop410(t, dataDir, "one", sampleManifest("one", parquet, start410), parquet)
	w := watcher410(cat, dataDir)
	w.staged = func(string) { _ = cat.Close() }
	for range 2 {
		sweep410(t, w)
	}
	if left, _ := filepath.Glob(filepath.Join(dataDir, "import", "one.*")); len(left) != 3 {
		t.Errorf("in import/: %v", left)
	}
	again, err := catalog.Open(ctx, filepath.Join(dataDir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = again.Close() })
	sweep410(t, watcher410(again, dataDir))
	if _, err := again.GetSegment(ctx, "one"); err != nil {
		t.Error(err)
	}
}
