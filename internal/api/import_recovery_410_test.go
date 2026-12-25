package api

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
)

var start410 = time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)

func logged410(w *ImportWatcher) *bytes.Buffer {
	var buf bytes.Buffer
	w.logger = slog.New(slog.NewTextHandler(&buf, nil))
	return &buf
}

func sweep410(t *testing.T, w *ImportWatcher) {
	t.Helper()
	if err := w.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// #410: the catalog records the size of the file received, not the one
// its manifest claims, and negative counts are refused.
func TestImport410_Sizes(t *testing.T) {
	parquet := parquetBytes("payload")
	srv, cat, dataDir := newImportServer(t)
	check := func(id string) {
		t.Helper()
		seg, err := cat.GetSegment(context.Background(), id)
		if err != nil || seg.SizeBytes != int64(len(parquet)) || seg.SizeCompressed.Int64 != int64(len(parquet)) {
			t.Errorf("%s: %+v, %v", id, seg, err)
		}
	}
	m := sampleManifest("http", parquet, start410)
	m.SizeBytes, m.SizeCompressed = 1<<50, 1<<49
	if rr := postImport410(t, srv, m, parquet); rr.Code != http.StatusCreated || strings.Contains(rr.Body.String(), "1125899906842624") {
		t.Fatalf("%d %s", rr.Code, rr.Body)
	}
	check("http")
	m.SegmentID = "watched"
	drop410(t, dataDir, "watched", m, parquet)
	w := watcher410(cat, dataDir)
	log := logged410(w)
	sweep410(t, w)
	check("watched")
	if !strings.Contains(log.String(), "size_bytes=1125899906842624") || !strings.Contains(log.String(), "segment_id=watched") {
		t.Errorf("log %s", log)
	}

	for name, set := range map[string]func(*segments.Manifest){
		"rows":       func(m *segments.Manifest) { m.RowCount = -1 },
		"bytes":      func(m *segments.Manifest) { m.SizeBytes = -1 },
		"compressed": func(m *segments.Manifest) { m.SizeCompressed = -1 },
	} {
		m := sampleManifest(name, parquet, start410)
		set(&m)
		if rr := postImport410(t, srv, m, parquet); rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "negative") {
			t.Errorf("%s: %d %s", name, rr.Code, rr.Body)
		}
		drop410(t, dataDir, name, m, parquet)
		sweep410(t, w)
		if _, err := cat.GetSegment(context.Background(), name); err != sql.ErrNoRows {
			t.Errorf("%s registered: %v", name, err)
		}
	}
}

// #410: a rehydrate records the size of the file it downloaded.
func TestRehydrate410_RealSize(t *testing.T) {
	be := newRetrieveBackend()
	srv, cat, _ := newRehydrateServer(t, be)
	content := []byte("parquet-payload")
	registerArchivedSegment(t, cat, be, "202604120100", start410, start410.Add(time.Hour), content)
	m := be.manifests["202604120100"]
	m.SizeBytes = 1 << 50
	be.manifests["202604120100"] = m
	if rr := postJSON(t, srv, "/api/rehydrate", `{"segment_id":"202604120100"}`); rr.Code != http.StatusAccepted {
		t.Fatalf("%d %s", rr.Code, rr.Body)
	}
	if seg := waitForState(t, cat, "202604120100", catalog.StateRehydrated); seg.SizeBytes != int64(len(content)) {
		t.Fatalf("size %d", seg.SizeBytes)
	}
}

// #410: a manifest over the limit is refused, by the watcher before it
// is copied.
func TestImport410_HugeManifest(t *testing.T) {
	parquet := parquetBytes("payload")
	srv, cat, dataDir := newImportServer(t)
	m := sampleManifest("huge", parquet, start410)
	m.SourceNames = []string{strings.Repeat("a", segments.MaxManifestBytes)}
	if rr := postImport410(t, srv, m, parquet); rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "larger than") {
		t.Fatalf("%d %.300s", rr.Code, rr.Body)
	}
	drop410(t, dataDir, "huge", m, parquet)
	w := watcher410(cat, dataDir)
	root, err := os.OpenRoot(filepath.Join(dataDir, "import"))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	dst := filepath.Join(dataDir, "copy")
	if _, err := w.stage(context.Background(), root, "huge.manifest.json", dst, segments.MaxManifestBytes); err == nil {
		t.Error("copied")
	}
	if _, err := os.Stat(dst); !os.IsNotExist(err) {
		t.Errorf("the copy was started: %v", err)
	}
	sweep410(t, w)
	reason, _ := os.ReadFile(filepath.Join(dataDir, "import", "failed", "huge", "error.txt"))
	if !strings.Contains(string(reason), "larger than") {
		t.Errorf("error.txt %q", reason)
	}
}

// #410: error.txt does not give away the hash of the file, which may be
// a hard link to one the person who dropped it cannot read.
func TestImportWatcher410_HashStaysInTheLog(t *testing.T) {
	parquet := parquetBytes("payload")
	_, cat, dataDir := newImportServer(t)
	m := sampleManifest("one", parquet, start410)
	m.ParquetSHA256 = sha256Hex([]byte("other"))
	drop410(t, dataDir, "one", m, parquet)
	w := watcher410(cat, dataDir)
	log := logged410(w)
	sweep410(t, w)
	reason, _ := os.ReadFile(filepath.Join(dataDir, "import", "failed", "one", "error.txt"))
	if !strings.Contains(string(reason), "sha mismatch") || strings.Contains(string(reason), sha256Hex(parquet)) {
		t.Errorf("error.txt %q", reason)
	}
	if !strings.Contains(log.String(), sha256Hex(parquet)) {
		t.Errorf("log %s", log)
	}
}

// #410: the copy is no more readable than the original.
func TestImportWatcher410_Mode(t *testing.T) {
	parquet := parquetBytes("payload")
	_, cat, dataDir := newImportServer(t)
	for id, modes := range map[string][2]os.FileMode{"a": {0o600, 0o600}, "b": {0o640, 0o640}, "c": {0o777, 0o644}, "d": {0o440, 0o440}} {
		drop410(t, dataDir, id, sampleManifest(id, parquet, start410), parquet)
		for _, s := range []string{".parquet", ".manifest.json"} {
			if err := os.Chmod(filepath.Join(dataDir, "import", id+s), modes[0]); err != nil {
				t.Fatal(err)
			}
		}
		sweep410(t, watcher410(cat, dataDir))
		for _, name := range []string{segments.ParquetFilename(id), segments.ManifestFilename(id)} {
			st, err := os.Stat(filepath.Join(dataDir, "rehydrated", name))
			if err != nil || st.Mode().Perm() != modes[1] {
				t.Errorf("%s from %v: %v, %v", name, modes[0], st, err)
			}
		}
	}
}

// #410: a folder the watcher could not move a triplet to stops it before
// it copies anything, the message names it, and fixing it is enough.
func TestImportWatcher410_UnusableFolders(t *testing.T) {
	parquet := parquetBytes("payload")
	outside := t.TempDir()
	for _, c := range []struct{ dir, id string }{
		{"failed", "bad"}, {"imported", "one"}, {"failed/one", "bad"}, {"imported/one", "one"},
	} {
		for _, kind := range []string{"link", "file"} {
			t.Run(c.dir+" "+kind, func(t *testing.T) {
				_, cat, dataDir := newImportServer(t)
				m := sampleManifest("one", parquet, start410)
				if c.id == "bad" {
					m.ParquetSHA256 = sha256Hex([]byte("other"))
				}
				drop410(t, dataDir, "one", m, parquet)
				path := filepath.Join(dataDir, "import", c.dir)
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if kind == "link" {
					if err := os.Symlink(outside, path); err != nil {
						t.Fatal(err)
					}
				} else {
					write410(t, path, []byte("x"))
				}
				w := watcher410(cat, dataDir)
				log := logged410(w)
				hashed := 0
				w.copied = func(name string) {
					if strings.HasSuffix(name, ".parquet") {
						hashed++
					}
				}
				for range 2 {
					err := w.Sweep(context.Background())
					said := log.String()
					if err != nil {
						said += err.Error()
					}
					if !strings.Contains(strings.ReplaceAll(said, `\"`, `"`), `"import/`+c.dir+`"`) || !strings.Contains(said, "replace or remove it") {
						t.Fatalf("said %s", said)
					}
				}
				if hashed != 0 {
					t.Errorf("copied the Parquet %d times", hashed)
				}
				if left, _ := filepath.Glob(filepath.Join(dataDir, "import", "one.*")); len(left) != 3 {
					t.Errorf("in import/: %v", left)
				}
				if got := tree410(t, outside); len(got) != 0 {
					t.Errorf("written outside: %v", got)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				sweep410(t, w)
				if left, _ := filepath.Glob(filepath.Join(dataDir, "import", "one.*")); len(left) != 0 {
					t.Errorf("after the fix, in import/: %v", left)
				}
			})
		}
	}
}

// #410: a triplet that stays in import/ all the same is read once, until
// it changes.
func TestImportWatcher410_StuckTriplet(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores the folder's permissions")
	}
	parquet := parquetBytes("payload")
	_, cat, dataDir := newImportServer(t)
	drop410(t, dataDir, "one", sampleManifest("one", parquet, start410), parquet)
	importDir := filepath.Join(dataDir, "import")
	w := watcher410(cat, dataDir)
	copies := 0
	w.copied = func(string) { copies++ }
	w.staged = func(string) { _ = os.Chmod(importDir, 0o555) }
	t.Cleanup(func() { _ = os.Chmod(importDir, 0o755) })
	sweep410(t, w)
	if _, err := cat.GetSegment(context.Background(), "one"); err != nil || copies != 2 {
		t.Fatalf("%d copies, %v", copies, err)
	}
	_ = os.Chmod(importDir, 0o755)
	w.staged = nil
	sweep410(t, w)
	if copies != 2 {
		t.Fatalf("read again: %d copies", copies)
	}
	now := time.Now().Add(time.Minute)
	if err := os.Chtimes(filepath.Join(importDir, "one.ready"), now, now); err != nil {
		t.Fatal(err)
	}
	sweep410(t, w)
	if left, _ := filepath.Glob(filepath.Join(importDir, "one.*")); len(left) != 0 {
		t.Errorf("in import/: %v", left)
	}
	if _, err := os.Stat(filepath.Join(importDir, "imported", "one", "one.ready")); err != nil {
		t.Error(err)
	}
}

// #410: a stop between the insert and the tidying up leaves the triplet
// in import/, and the next start finishes it instead of failing it.
func TestImportWatcher410_FinishesAfterACrash(t *testing.T) {
	parquet := parquetBytes("payload")
	other := parquetBytes("other")
	for name, c := range map[string]struct {
		m       segments.Manifest
		parquet []byte
		prepare func(cat *catalog.Catalog, file string) error
		ok      bool
	}{
		"same triplet":         {m: sampleManifest("one", parquet, start410), parquet: parquet, ok: true},
		"other bytes":          {m: sampleManifest("one", parquet, start410), parquet: other},
		"other import":         {m: sampleManifest("one", other, start410), parquet: other},
		"its file is gone":     {m: sampleManifest("one", parquet, start410), parquet: parquet, prepare: func(_ *catalog.Catalog, f string) error { return os.Remove(f) }},
		"its file was changed": {m: sampleManifest("one", parquet, start410), parquet: parquet, prepare: func(_ *catalog.Catalog, f string) error { return os.WriteFile(f, other, 0o644) }},
		"its file is a link": {m: sampleManifest("one", parquet, start410), parquet: parquet, prepare: func(_ *catalog.Catalog, f string) error {
			return errors.Join(os.Rename(f, f+".moved"), os.Symlink(filepath.Base(f)+".moved", f))
		}},
		"no longer present": {m: sampleManifest("one", parquet, start410), parquet: parquet, prepare: func(c *catalog.Catalog, _ string) error {
			return c.ClearLocalFile(context.Background(), "one", catalog.StateLost)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			_, cat, dataDir := newImportServer(t)
			drop410(t, dataDir, "one", sampleManifest("one", parquet, start410), parquet)
			sweep410(t, watcher410(cat, dataDir))
			file := filepath.Join(dataDir, "rehydrated", "segment-one.parquet")
			if c.prepare != nil {
				if err := c.prepare(cat, file); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.RemoveAll(filepath.Join(dataDir, "import", "imported", "one")); err != nil {
				t.Fatal(err)
			}
			drop410(t, dataDir, "one", c.m, c.parquet)
			sweep410(t, watcher410(cat, dataDir))
			got := tree410(t, dataDir)
			_, done := got["import/imported/one/one.ready"]
			_, failed := got["import/failed/one/one.parquet"]
			if done != c.ok || failed == c.ok {
				t.Errorf("imported %v, failed %v: %v", done, failed, got)
			}
			if _, left := got["import/one.parquet"]; left {
				t.Error("the Parquet is still in import/")
			}
		})
	}
}

// #410: an import cancelled while its row is inserted never leaves a row
// whose files were removed, nor files without a row.
func TestImport410_CancelledInsert(t *testing.T) {
	parquet := parquetBytes("payload")
	srv, cat, dataDir := newImportServer(t)
	rows := 0
	for i := range 80 {
		for _, route := range []string{"http", "watch"} {
			id := route + "-" + time.Duration(i).String()
			ctx, cancel := context.WithCancel(context.Background())
			final := filepath.Join(dataDir, "rehydrated", segments.ManifestFilename(id))
			go func() {
				defer cancel()
				for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
					if _, err := os.Stat(final); err == nil {
						time.Sleep(time.Duration(i%40) * 25 * time.Microsecond)
						return
					}
				}
			}()
			m := sampleManifest(id, parquet, start410)
			if route == "http" {
				buf, _ := m.Encode()
				body, ct := buildMultipartBody(t, parquet, buf)
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/import", body)
				req.Header.Set("Content-Type", ct)
				srv.Handler().ServeHTTP(httptest.NewRecorder(), req)
			} else {
				drop410(t, dataDir, id, m, parquet)
				_ = watcher410(cat, dataDir).Sweep(ctx)
			}
			cancel()
			_, err := cat.GetSegment(context.Background(), id)
			_, ferr := os.Stat(filepath.Join(dataDir, "rehydrated", segments.ParquetFilename(id)))
			if (err == nil) != (ferr == nil) {
				t.Errorf("%s: row %v, file %v", id, err, ferr)
			}
			if err == nil {
				rows++
			}
		}
	}
	t.Logf("%d of 160 registered", rows)
}

// #410: a row whose id holds a path can be evicted through the API.
func TestAPI410_EvictsPathIDs(t *testing.T) {
	srv, cat, dataDir := newImportServer(t)
	victim := filepath.Join(dataDir, "outside.parquet")
	write410(t, victim, []byte("mine"))
	evict := time.Now().UTC().Add(time.Hour)
	for _, id := range []string{"x/../../outside", "50%2F", "..", "a b"} {
		if err := cat.InsertSegment(context.Background(), catalog.Segment{
			ID: id, State: catalog.StateRehydrated, TimeStart: start410, TimeEnd: start410.Add(time.Hour), RowCount: 1, SizeBytes: 4,
			LocalPath: sql.NullString{String: victim, Valid: true}, EvictAfter: sql.NullTime{Time: evict, Valid: true}, CreatedAt: start410,
		}); err != nil {
			t.Fatal(err)
		}
		do := func(method, body string) int {
			req := httptest.NewRequest(method, "/api/rehydrated/"+strings.ReplaceAll(url.PathEscape(id), ".", "%2E"), strings.NewReader(body))
			rr := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rr, req)
			return rr.Code
		}
		if code := do(http.MethodPatch, `{"extend_days":2}`); code != http.StatusOK {
			t.Errorf("%q: extend %d", id, code)
		}
		if code := do(http.MethodDelete, ""); code != http.StatusNoContent {
			t.Errorf("%q: evict %d", id, code)
		}
		if seg, err := cat.GetSegment(context.Background(), id); err != nil || seg.State != catalog.StateLost {
			t.Errorf("%q: %+v, %v", id, seg, err)
		}
		if id == "x/../../outside" {
			if _, err := os.Stat(victim); err != nil {
				t.Errorf("deleted the file outside the folders: %v", err)
			}
		}
	}
}

// #410: the names Logpond uses in import/ can be given to any folder
// there by whoever can write to it, so it never empties one.
func TestImportWatcher410_NeverEmptiesFolders(t *testing.T) {
	parquet := parquetBytes("payload")
	_, cat, dataDir := newImportServer(t)
	in := func(p ...string) string { return filepath.Join(append([]string{dataDir, "import"}, p...)...) }
	kept := []string{in(".logpond-check", "keep"), in("failed", ".logpond-check", "keep"), in("failed", "bad", "bad.parquet", "keep")}
	for _, p := range kept {
		write410(t, p, []byte("keep"))
	}
	if err := os.Chmod(in(".logpond-check"), 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(in(".logpond-check"), 0o755) })
	bad := sampleManifest("bad", parquet, start410)
	bad.ParquetSHA256 = sha256Hex([]byte("other"))
	drop410(t, dataDir, "bad", bad, parquet)
	drop410(t, dataDir, "good", sampleManifest("good", parquet, start410), parquet)
	w := watcher410(cat, dataDir)
	for range 2 {
		sweep410(t, w)
	}
	for _, p := range kept {
		if b, err := os.ReadFile(p); err != nil || string(b) != "keep" {
			t.Errorf("%s: %q, %v", p, b, err)
		}
	}
	if _, err := cat.GetSegment(context.Background(), "good"); err != nil {
		t.Errorf("good: %v", err)
	}
	for _, dir := range []string{in(), in("failed"), in("imported")} {
		if left, _ := filepath.Glob(filepath.Join(dir, ".logpond-check-*")); len(left) != 0 {
			t.Errorf("left behind: %v", left)
		}
	}
}

// #410: a file that is not a Parquet is refused by the watcher too.
func TestImportWatcher410_NotParquet(t *testing.T) {
	_, cat, dataDir := newImportServer(t)
	zeros := make([]byte, 1<<16)
	drop410(t, dataDir, "one", sampleManifest("one", zeros, start410), zeros)
	sweep410(t, watcher410(cat, dataDir))
	if _, err := cat.GetSegment(context.Background(), "one"); err != sql.ErrNoRows {
		t.Errorf("registered: %v", err)
	}
	reason, _ := os.ReadFile(filepath.Join(dataDir, "import", "failed", "one", "error.txt"))
	if !strings.Contains(string(reason), "not a Parquet") {
		t.Errorf("error.txt %q", reason)
	}
}

// #410: the segment may be evicted or its file damaged while the dropped
// copy is read; that copy is then kept. Once the stored file is checked,
// nothing removes it until the dropped one is gone.
func TestImportWatcher410_RecoveryKeepsAGoodCopy(t *testing.T) {
	parquet := parquetBytes("payload")
	for _, how := range []string{"evicted", "evicted, file left", "damaged", "left alone"} {
		t.Run(how, func(t *testing.T) {
			_, cat, dataDir := newImportServer(t)
			m := sampleManifest("one", parquet, start410)
			drop410(t, dataDir, "one", m, parquet)
			w := watcher410(cat, dataDir)
			sweep410(t, w)
			drop410(t, dataDir, "one", m, parquet)
			calls := ""
			w.recovering = func(read string) {
				calls += read + " "
				unlock, free := segmentlock.TryLock("one")
				if free {
					defer unlock()
				}
				if free != (read == "dropped") {
					t.Errorf("after reading the %s file, the lock is free: %v", read, free)
				}
				if read != "dropped" {
					return
				}
				seg, err := cat.GetSegment(context.Background(), "one")
				switch {
				case err != nil:
				case how == "evicted":
					err = rehydration.Evict(context.Background(), cat, seg)
				case how == "evicted, file left":
					if err = rehydration.Evict(context.Background(), cat, seg); err == nil {
						err = os.WriteFile(seg.LocalPath.String, parquet, 0o600)
					}
				case how == "damaged":
					err = os.Truncate(seg.LocalPath.String, 0)
				}
				if err != nil {
					t.Error(err)
				}
			}
			sweep410(t, w)
			got := tree410(t, dataDir)
			want, kept := "dropped ", "import/failed/one/one.parquet"
			if how == "left alone" {
				want, kept = "dropped stored ", "rehydrated/segment-one.parquet"
			}
			if calls != want || got[kept] != string(parquet) {
				t.Errorf("read %q, files %v", calls, got)
			}
		})
	}
}
