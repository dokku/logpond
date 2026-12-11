package rehydration

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

func openCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	return cat
}

func addArchived(t *testing.T, cat *catalog.Catalog, id, localPath string) {
	t.Helper()
	now := time.Now().UTC()
	seg := catalog.Segment{
		ID: id, State: catalog.StateArchived, TimeStart: now.Add(-time.Hour), TimeEnd: now,
		RowCount: 1, SizeBytes: 1, CreatedAt: now,
		S3URL: sql.NullString{String: "s3://b/" + id, Valid: true},
	}
	if localPath != "" {
		seg.LocalPath = sql.NullString{String: localPath, Valid: true}
	}
	if err := cat.InsertSegment(context.Background(), seg); err != nil {
		t.Fatal(err)
	}
}

// addRehydrated adds a rehydrated segment with a real file in dir.
func addRehydrated(t *testing.T, cat *catalog.Catalog, dir, id string, evict *time.Time) string {
	t.Helper()
	addArchived(t, cat, id, "")
	p := filepath.Join(dir, segments.ParquetFilename(id))
	if err := os.WriteFile(p, []byte("PAR1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := cat.MarkSegmentRehydrated(context.Background(), id, catalog.RehydrateUpdate{LocalPath: p, EvictAfter: evict}); err != nil {
		t.Fatal(err)
	}
	return p
}

func limitOf(t *testing.T, cat *catalog.Catalog, id string) *time.Time {
	t.Helper()
	seg, err := cat.GetSegment(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return evictPtr(seg)
}

func at(t time.Time) *time.Time { return &t }

func TestUpdate(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat := openCatalog(t)
	now := time.Now().UTC()

	addRehydrated(t, cat, dir, "timed", at(now.Add(3*Day)))
	_, after, err := Update(ctx, cat, "timed", Op{Kind: OpExtend, Days: 7}, now)
	if err != nil || !after.EvictAfter.Time.Equal(now.Add(10*Day)) {
		t.Fatalf("extend adds to the current limit: %v %v", after.EvictAfter, err)
	}

	addRehydrated(t, cat, dir, "expired", at(now.Add(-time.Hour)))
	_, after, err = Update(ctx, cat, "expired", Op{Kind: OpExtend, Days: 1}, now)
	if err != nil || !after.EvictAfter.Time.Equal(now.Add(Day)) {
		t.Fatalf("expired extends from now: %v %v", after.EvictAfter, err)
	}

	if _, _, err := Update(ctx, cat, "timed", Op{Kind: OpExtend, Days: 360}, now); codeOf(err) != CodeInvalidTTLDays {
		t.Fatalf("over the cap: %v", err)
	}

	addRehydrated(t, cat, dir, "pinned", nil)
	if _, _, err := Update(ctx, cat, "pinned", Op{Kind: OpExtend, Days: 1}, now); codeOf(err) != CodeSegmentPersistent {
		t.Fatalf("extend on pinned: %v", err)
	}
	before, after, err := Update(ctx, cat, "pinned", Op{Kind: OpPin}, now)
	if err != nil || after.EvictAfter.Valid || before.EvictAfter.Valid {
		t.Fatalf("pin on pinned is a no-op: %v", err)
	}
	_, after, err = Update(ctx, cat, "pinned", Op{Kind: OpSetLimit, Days: 2}, now)
	if err != nil || !after.EvictAfter.Time.Equal(now.Add(2*Day)) {
		t.Fatalf("set on pinned: %v %v", after.EvictAfter, err)
	}
	_, after, err = Update(ctx, cat, "timed", Op{Kind: OpSetLimit, Days: 1}, now)
	if err != nil || !after.EvictAfter.Time.Equal(now.Add(Day)) {
		t.Fatalf("set on timed: %v %v", after.EvictAfter, err)
	}
	_, after, err = Update(ctx, cat, "timed", Op{Kind: OpPin}, now)
	if err != nil || after.EvictAfter.Valid {
		t.Fatalf("pin on timed: %v", err)
	}

	if _, _, err := Update(ctx, cat, "missing", Op{Kind: OpPin}, now); codeOf(err) != CodeNotFound {
		t.Fatalf("missing: %v", err)
	}
	addArchived(t, cat, "arch", "")
	if _, _, err := Update(ctx, cat, "arch", Op{Kind: OpPin}, now); codeOf(err) != CodeNotRehydrated {
		t.Fatalf("archived: %v", err)
	}
	for _, d := range []int{0, 366} {
		if _, _, err := Update(ctx, cat, "expired", Op{Kind: OpSetLimit, Days: d}, now); codeOf(err) != CodeInvalidTTLDays {
			t.Fatalf("set days %d: %v", d, err)
		}
	}
}

func TestUpdate_ConcurrentExtendsBothApply(t *testing.T) {
	ctx := context.Background()
	cat := openCatalog(t)
	now := time.Now().UTC()
	start := now.Add(Day)
	addRehydrated(t, cat, t.TempDir(), "c", &start)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := Update(ctx, cat, "c", Op{Kind: OpExtend, Days: 1}, now)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := limitOf(t, cat, "c"); got == nil || !got.Equal(start.Add(2*Day)) {
		t.Fatalf("limit = %v, want %v", got, start.Add(2*Day))
	}
}

func TestBump(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat := openCatalog(t)
	now := time.Now().UTC()

	addRehydrated(t, cat, dir, "long", at(now.Add(30*Day)))
	if r, err := Bump(ctx, cat, "long", Keep{Days: 1}, now); err != nil || r != Unchanged {
		t.Fatalf("shorter request: %v %v", r, err)
	}
	if got := limitOf(t, cat, "long"); !got.Equal(now.Add(30 * Day)) {
		t.Fatalf("limit changed: %v", got)
	}
	if r, _ := Bump(ctx, cat, "long", Keep{Days: 60}, now); r != Lengthened {
		t.Fatalf("longer request: %v", r)
	}
	addRehydrated(t, cat, dir, "pin", nil)
	if r, _ := Bump(ctx, cat, "pin", Keep{Days: 7}, now); r != Unchanged {
		t.Fatalf("timed request on pinned: %v", r)
	}
	if got := limitOf(t, cat, "pin"); got != nil {
		t.Fatal("un-pinned")
	}
	if r, _ := Bump(ctx, cat, "long", Keep{Persistent: true}, now); r != Lengthened || limitOf(t, cat, "long") != nil {
		t.Fatalf("persistent pins: %v", r)
	}
	addArchived(t, cat, "gone", "")
	if r, err := Bump(ctx, cat, "gone", Keep{Days: 7}, now); err != nil || r != NotRehydrated {
		t.Fatalf("archived: %v %v", r, err)
	}
}

// fakeRetrieve writes a parquet and manifest into dir and counts calls.
func fakeRetrieve(dir string, calls *int32, wait <-chan struct{}) Retrieve {
	return func(ctx context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		atomic.AddInt32(calls, 1)
		if wait != nil {
			<-wait
		}
		p := filepath.Join(dir, segments.ParquetFilename(seg.ID))
		if err := os.WriteFile(p, []byte("PAR1"), 0o644); err != nil {
			return catalog.RehydrateUpdate{}, err
		}
		_ = os.WriteFile(filepath.Join(dir, segments.ManifestFilename(seg.ID)), []byte("{}"), 0o644)
		return catalog.RehydrateUpdate{LocalPath: p, RowCount: 5}, nil
	}
}

func TestSettle(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat := openCatalog(t)
	now := time.Now().UTC()
	opts := SettleOptions{Now: func() time.Time { return now }}
	var calls int32

	// Archived: downloads and marks with the choice.
	addArchived(t, cat, "a", "")
	res, err := Settle(ctx, cat, "a", Keep{Days: 1}, fakeRetrieve(dir, &calls, nil), opts)
	if err != nil || !res.Downloaded || !limitOf(t, cat, "a").Equal(now.Add(Day)) {
		t.Fatalf("archived: %+v %v", res, err)
	}

	// Already rehydrated with a longer limit: nothing downloaded, limit kept.
	calls = 0
	addRehydrated(t, cat, dir, "long", at(now.Add(30*Day)))
	res, err = Settle(ctx, cat, "long", Keep{Days: 1}, fakeRetrieve(dir, &calls, nil), opts)
	if err != nil || res.Downloaded || calls != 0 || res.Bump != Unchanged || !limitOf(t, cat, "long").Equal(now.Add(30*Day)) {
		t.Fatalf("shorter on longer: %+v %v calls=%d", res, err, calls)
	}
	// Pinned and a timed request: stays pinned.
	addRehydrated(t, cat, dir, "pin", nil)
	res, _ = Settle(ctx, cat, "pin", Keep{Days: 7}, fakeRetrieve(dir, &calls, nil), opts)
	if res.Downloaded || limitOf(t, cat, "pin") != nil {
		t.Fatalf("pinned: %+v", res)
	}

	// Rehydrated but its file is missing: re-downloaded, limit only lengthened.
	p := addRehydrated(t, cat, dir, "missing", at(now.Add(30*Day)))
	_ = os.Remove(p)
	calls = 0
	res, err = Settle(ctx, cat, "missing", Keep{Days: 1}, fakeRetrieve(dir, &calls, nil), opts)
	if err != nil || calls != 1 || !limitOf(t, cat, "missing").Equal(now.Add(30*Day)) {
		t.Fatalf("missing file: %+v %v", res, err)
	}
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("file not restored: %v", err)
	}

	// Archived with a local copy kept: the old file is removed after the mark.
	old := filepath.Join(t.TempDir(), "sealed.parquet")
	_ = os.WriteFile(old, []byte("PAR1"), 0o644)
	addArchived(t, cat, "kept", old)
	if _, err := Settle(ctx, cat, "kept", Keep{Days: 7}, fakeRetrieve(dir, &calls, nil), opts); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old sealed file left: %v", err)
	}
	// ... but not while a query reads the segment.
	old2 := filepath.Join(t.TempDir(), "sealed2.parquet")
	_ = os.WriteFile(old2, []byte("PAR1"), 0o644)
	addArchived(t, cat, "busy", old2)
	busyOpts := opts
	busyOpts.Hold = func(string) (func(), bool) { return nil, false }
	if _, err := Settle(ctx, cat, "busy", Keep{Days: 7}, fakeRetrieve(dir, &calls, nil), busyOpts); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old2); err != nil {
		t.Fatalf("busy segment's old file removed: %v", err)
	}
}

func TestSettle_ConcurrentRetrievesOnce(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat := openCatalog(t)
	addArchived(t, cat, "x", "")
	var calls int32
	release := make(chan struct{})
	retrieve := fakeRetrieve(dir, &calls, release)
	results := make(chan SettleResult, 2)
	var wg sync.WaitGroup
	for _, keep := range []Keep{{Persistent: true}, {Days: 1}} {
		wg.Add(1)
		go func(k Keep) {
			defer wg.Done()
			r, err := Settle(ctx, cat, "x", k, retrieve, SettleOptions{})
			if err != nil {
				t.Error(err)
			}
			results <- r
		}(keep)
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	close(results)
	if calls != 1 {
		t.Fatalf("retrieve called %d times", calls)
	}
	downloads := 0
	for r := range results {
		if r.Downloaded {
			downloads++
		} else if r.Bump != Lengthened && r.Bump != Unchanged {
			t.Fatalf("second call: %+v", r)
		}
	}
	if downloads != 1 {
		t.Fatalf("downloads = %d", downloads)
	}
	// Whichever order they ran in, the pinned choice wins.
	if limitOf(t, cat, "x") != nil {
		t.Fatal("persistent choice lost")
	}
}

func TestSettle_CatalogErrorRemovesDownload(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat := openCatalog(t)
	addArchived(t, cat, "e", "")
	var calls int32
	inner := fakeRetrieve(dir, &calls, nil)
	// Close the catalog during the download so the mark fails.
	retrieve := func(ctx context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		u, err := inner(ctx, seg)
		_ = cat.Close()
		return u, err
	}
	if _, err := Settle(ctx, cat, "e", Keep{Days: 1}, retrieve, SettleOptions{}); err == nil {
		t.Fatal("want a catalog error")
	}
	for _, name := range []string{segments.ParquetFilename("e"), segments.ManifestFilename("e")} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s left behind: %v", name, err)
		}
	}
}

// When the mark fails, an "archived, local copy kept" segment keeps its
// old file: it is removed only after a successful mark.
func TestSettle_CatalogErrorLeavesOldFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat := openCatalog(t)
	old := filepath.Join(t.TempDir(), "sealed.parquet")
	_ = os.WriteFile(old, []byte("PAR1"), 0o644)
	addArchived(t, cat, "k", old)
	var calls int32
	inner := fakeRetrieve(dir, &calls, nil)
	retrieve := func(ctx context.Context, seg catalog.Segment) (catalog.RehydrateUpdate, error) {
		u, err := inner(ctx, seg)
		_ = cat.Close()
		return u, err
	}
	if _, err := Settle(ctx, cat, "k", Keep{Days: 1}, retrieve, SettleOptions{}); err == nil {
		t.Fatal("want a catalog error")
	}
	if _, err := os.Stat(old); err != nil {
		t.Fatalf("old file removed: %v", err)
	}
}

func TestEvictExpired(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat := openCatalog(t)
	now := time.Now().UTC()
	p := addRehydrated(t, cat, dir, "old", at(now.Add(-time.Minute)))
	seg, _ := cat.GetSegment(ctx, "old")
	// An Extend lands after the sweep read the row.
	if _, _, err := Update(ctx, cat, "old", Op{Kind: OpExtend, Days: 1}, now); err != nil {
		t.Fatal(err)
	}
	if ok, err := EvictExpired(ctx, cat, seg); ok || err != nil {
		t.Fatalf("stale claim evicted: %v %v", ok, err)
	}
	if _, err := os.Stat(p); err != nil {
		t.Fatal("file removed despite the extend")
	}
	seg, _ = cat.GetSegment(ctx, "old")
	if ok, err := EvictExpired(ctx, cat, seg); !ok || err != nil {
		t.Fatalf("claim on current value: %v %v", ok, err)
	}
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("file left after eviction")
	}
	got, _ := cat.GetSegment(ctx, "old")
	if got.State != catalog.StateArchived {
		t.Fatalf("state %s", got.State)
	}
}

// forceLostUpdates moves the segment's limit by a second between each
// read and compare-and-set, the first n times, so those compare-and-sets
// lose.
func forceLostUpdates(t *testing.T, cat *catalog.Catalog, n int) *int {
	t.Helper()
	calls := 0
	beforeCAS = func(id string) {
		calls++
		if calls > n {
			return
		}
		cur := limitOf(t, cat, id)
		next := cur.Add(time.Second)
		if err := cat.SetEvictAfter(context.Background(), id, &next); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { beforeCAS = nil })
	return &calls
}

func TestUpdate_RetriesALostUpdateFromTheNewValue(t *testing.T) {
	cat := openCatalog(t)
	now := time.Now().UTC().Truncate(time.Second)
	evict := now.Add(Day)
	addRehydrated(t, cat, t.TempDir(), "r1", &evict)
	calls := forceLostUpdates(t, cat, 1)
	_, after, err := Update(context.Background(), cat, "r1", Op{Kind: OpExtend, Days: 1}, now)
	if err != nil {
		t.Fatal(err)
	}
	// The other writer's second is kept: the retry extends from it.
	if want := evict.Add(time.Second + Day); !after.EvictAfter.Time.Equal(want) || *calls != 2 {
		t.Fatalf("after = %v (calls %d), want %v", after.EvictAfter.Time, *calls, want)
	}
}

func TestUpdate_ConcurrentUpdateAfterThreeLostUpdates(t *testing.T) {
	cat := openCatalog(t)
	now := time.Now().UTC().Truncate(time.Second)
	evict := now.Add(Day)
	addRehydrated(t, cat, t.TempDir(), "r1", &evict)
	calls := forceLostUpdates(t, cat, casAttempts)
	_, _, err := Update(context.Background(), cat, "r1", Op{Kind: OpExtend, Days: 1}, now)
	var re *Error
	if !errors.As(err, &re) || re.Code != CodeConcurrentUpdate || *calls != casAttempts {
		t.Fatalf("err = %v (calls %d)", err, *calls)
	}
}

func TestBump_ConcurrentUpdateAfterThreeLostUpdates(t *testing.T) {
	cat := openCatalog(t)
	now := time.Now().UTC().Truncate(time.Second)
	evict := now.Add(Day)
	addRehydrated(t, cat, t.TempDir(), "r1", &evict)
	forceLostUpdates(t, cat, casAttempts)
	_, err := Bump(context.Background(), cat, "r1", Keep{Days: 7}, now)
	var re *Error
	if !errors.As(err, &re) || re.Code != CodeConcurrentUpdate {
		t.Fatalf("err = %v", err)
	}
}
