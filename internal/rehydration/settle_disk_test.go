package rehydration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

type warnLog struct {
	mu   sync.Mutex
	msgs []string
}

func (l *warnLog) Warn(msg string, _ ...any) {
	l.mu.Lock()
	l.msgs = append(l.msgs, msg)
	l.mu.Unlock()
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func listDir(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return fmt.Sprint(names)
}

// #144: a retrieve cancelled for a full disk, after the manifest
// finished and while the Parquet downloads, leaves neither file nor any
// .tmp; a file that existed before the retrieve is kept.
func TestSettle_CancelledRetrieveRemovesItsDownload(t *testing.T) {
	cat := openCatalog(t)
	dir := t.TempDir()
	const id = "202605121400"
	addArchived(t, cat, id, "")
	stray := filepath.Join(dir, segments.ParquetFilename(id)+".tmp")
	writeFile(t, stray, "older")
	retrieve := func(ctx context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		writeFile(t, filepath.Join(dir, segments.ManifestFilename(id)), "{}")
		writeFile(t, filepath.Join(dir, segments.ParquetFilename(id)), "PAR1")
		return catalog.RehydrateUpdate{}, context.Canceled
	}
	_, err := Settle(context.Background(), cat, id, Keep{Days: 1}, retrieve, SettleOptions{Dir: dir})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if got := listDir(t, dir); got != "["+segments.ParquetFilename(id)+".tmp]" {
		t.Fatalf("rehydrated/ holds %s, want only the file that was there before", got)
	}
}

// A restore whose download fails after the Parquet reached its final
// name (the row's local_path) removes it.
func TestSettle_FailedRestoreRemovesTheRowsPath(t *testing.T) {
	cat := openCatalog(t)
	dir := t.TempDir()
	const id = "202605121400"
	p := addRehydrated(t, cat, dir, id, nil)
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	retrieve := func(ctx context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		writeFile(t, p, "PAR1")
		return catalog.RehydrateUpdate{}, errors.New("sha mismatch")
	}
	if _, err := Settle(context.Background(), cat, id, Keep{Days: 1}, retrieve, SettleOptions{Dir: dir}); err == nil {
		t.Fatal("no error")
	}
	if got := listDir(t, dir); got != "[]" {
		t.Fatalf("rehydrated/ holds %s after a failed restore", got)
	}
}

// A catalog write that fails on the job's cancelled context and did not
// commit removes the download; the re-read uses a context that is not
// cancelled.
func TestSettle_UncommittedWriteRemovesTheDownload(t *testing.T) {
	cat := openCatalog(t)
	dir := t.TempDir()
	const id = "202605121400"
	addArchived(t, cat, id, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	retrieve := func(_ context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		p := filepath.Join(dir, segments.ParquetFilename(id))
		writeFile(t, p, "PAR1")
		writeFile(t, filepath.Join(dir, segments.ManifestFilename(id)), "{}")
		cancel()
		return catalog.RehydrateUpdate{LocalPath: p}, nil
	}
	if _, err := Settle(ctx, cat, id, Keep{Days: 1}, retrieve, SettleOptions{Dir: dir}); err == nil {
		t.Fatal("no error from the cancelled catalog write")
	}
	if got := listDir(t, dir); got != "[]" {
		t.Fatalf("rehydrated/ holds %s after an uncommitted write", got)
	}
	seg, _ := cat.GetSegment(context.Background(), id)
	if seg.State != catalog.StateArchived {
		t.Fatalf("state %s", seg.State)
	}
}

// When the re-read fails too, the files are kept and a warning names
// them.
func TestSettle_UnreadableCatalogKeepsTheDownload(t *testing.T) {
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	const id = "202605121400"
	addArchived(t, cat, id, "")
	retrieve := func(_ context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		p := filepath.Join(dir, segments.ParquetFilename(id))
		writeFile(t, p, "PAR1")
		_ = cat.Close()
		return catalog.RehydrateUpdate{LocalPath: p}, nil
	}
	log := &warnLog{}
	if _, err := Settle(context.Background(), cat, id, Keep{Days: 1}, retrieve, SettleOptions{Dir: dir, Logger: log, Now: time.Now}); err == nil {
		t.Fatal("no error from the failed catalog write")
	}
	if got := listDir(t, dir); got != "["+segments.ParquetFilename(id)+"]" {
		t.Fatalf("rehydrated/ holds %s, want the download kept", got)
	}
	if len(log.msgs) != 1 {
		t.Fatalf("warnings %v", log.msgs)
	}
}
