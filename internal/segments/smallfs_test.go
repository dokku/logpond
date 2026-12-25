package segments_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// #144: end to end on a real small filesystem. Skipped unless
// LOGPOND_TEST_SMALL_FS names an empty mount of 512MB to 2GB, such as
// `hdiutil create -size 1g -fs HFS+ -volname lpsmall x.dmg && hdiutil
// attach x.dmg` on macOS (LOGPOND_TEST_SMALL_FS=/Volumes/lpsmall), or
// `docker run --tmpfs /small:size=1g` on Linux.

const smallReserve = int64(128) << 20

func smallFS(t *testing.T) string {
	t.Helper()
	root := os.Getenv("LOGPOND_TEST_SMALL_FS")
	if root == "" {
		t.Skip("LOGPOND_TEST_SMALL_FS is not set")
	}
	u, err := diskspace.Measure(root)
	if err != nil {
		t.Fatal(err)
	}
	if u.Total < 512<<20 || u.Total > 2<<30 {
		t.Fatalf("%s is %d bytes, want a filesystem of 512MB to 2GB", root, u.Total)
	}
	dir, err := os.MkdirTemp(root, "logpond-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// fillTo writes a filler file until free space is at most free, and
// returns its path.
func fillTo(t *testing.T, root string, free int64) string {
	t.Helper()
	path := filepath.Join(root, "filler")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	t.Cleanup(func() { _ = os.Remove(path) })
	chunk := make([]byte, 1<<20)
	for {
		u, err := diskspace.Measure(root)
		if err != nil {
			t.Fatal(err)
		}
		if u.Free <= free {
			break
		}
		n := min(int64(len(chunk)), u.Free-free)
		if _, err := f.Write(chunk[:max(n, 4096)]); err != nil {
			break // the disk is full
		}
	}
	_ = f.Sync()
	return path
}

func smallMonitor(t *testing.T, dir string, clock *fakeClock) *diskspace.Monitor {
	t.Helper()
	m, err := diskspace.New(diskspace.Options{
		Dirs:  []diskspace.Dir{{Name: "data", Path: dir}},
		Terms: diskspace.Terms{Explicit: smallReserve, ExpectedGrowth: 1 << 20, SealSeconds: 5, Window: time.Hour},
		Now:   clock.Now,
	})
	if err != nil || m == nil {
		t.Fatalf("monitor: %v", err)
	}
	return m
}

func randomEvents(rnd *rand.Rand, n, from int, at time.Time) []ingest.Event {
	out := make([]ingest.Event, n)
	for i := range out {
		b := make([]byte, 2000)
		for k := range b {
			b[k] = byte('a' + rnd.IntN(26))
		}
		out[i] = ingest.Event{Timestamp: at.Add(time.Duration(from+i) * time.Millisecond), Source: "default", Attributes: map[string]any{"n": from + i}, Rest: string(b)}
	}
	return out
}

// Ingest of 2KB events while a filler fills the disk: ingest is refused
// at the reserve, accepted events stay held, the seal that does not fit
// is delayed, and once the filler is gone every accepted event is
// stored once and sealed.
func TestSmallFS_IngestStopsAtReserveAndRecovers(t *testing.T) {
	dir := smallFS(t)
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	if err := os.MkdirAll(filepath.Join(dir, "segments", "active"), 0o755); err != nil {
		t.Fatal(err)
	}
	mon := smallMonitor(t, dir, clock)
	obs := &diskObs{}
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB", CheckpointBytes: 16 << 20,
		Catalog: cat, Now: clock.Now, Disk: mon, DiskObserver: obs,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	mon.SetSegments(mgr)

	buf := ingest.NewBuffer(64 << 20)
	var stored atomic.Int64
	flusher := ingest.NewFlusher(buf, 100*time.Millisecond, 0, func(ctx context.Context, batch []ingest.Event) ([]ingest.Event, error) {
		err := mgr.Flush(ctx, batch)
		if err == nil {
			stored.Add(int64(len(batch)))
			return nil, nil
		}
		var fe *segments.FlushError
		if !errors.As(err, &fe) {
			return batch, err
		}
		stored.Add(int64(len(fe.Stored)))
		return fe.Unstored, err
	}, nil)
	flusher.SetRetry(50*time.Millisecond, 500*time.Millisecond)
	mon.OnSpaceFreed(mgr.Kick)
	mon.OnSpaceFreed(flusher.Wake)
	fctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { flusher.Run(fctx); close(done) }()
	t.Cleanup(func() { stop(); <-done })

	filler := fillTo(t, filepath.Dir(dir), smallReserve+80<<20)
	rnd := rand.New(rand.NewPCG(3, 4))
	at := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	var accepted int
	refused := false
	for i := 0; i < 2000 && !refused; i++ {
		if mon.Sample().Level == diskspace.LevelFlood {
			refused = true
			break
		}
		evs := randomEvents(rnd, 500, accepted, at)
		if err := buf.Append(evs); err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		accepted += len(evs)
	}
	if !refused {
		t.Fatalf("ingest never reached the reserve after %d events", accepted)
	}
	t.Logf("reached the reserve after %d accepted events", accepted)
	free := mon.Sample().Free
	if free <= 0 {
		t.Fatal("the disk filled up")
	}

	// The closed hour's seal does not fit and is delayed.
	clock.Set(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if sealed, _ := mgr.SealOnce(ctx); len(sealed) != 0 {
		t.Fatalf("sealed %v with the disk at the reserve", sealed)
	}
	if obs.delayed.Load() == 0 {
		t.Fatal("the seal was not counted as delayed")
	}

	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	mon.Sample()
	deadline := time.Now().Add(60 * time.Second)
	for stored.Load() < int64(accepted) {
		if time.Now().After(deadline) {
			t.Fatalf("stored %d of %d accepted events", stored.Load(), accepted)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if sealed, err := mgr.SealOnce(ctx); err != nil || len(sealed) != 1 {
		t.Fatalf("seal once space freed: %v %v", sealed, err)
	}
	if n := parquetCount(t, filepath.Join(dir, "segments", "sealed", "segment-"+w13+".parquet")); n != int64(accepted) {
		t.Fatalf("sealed %d rows, want the %d accepted", n, accepted)
	}
}

// A restart with the disk full: recovery defers what fails and
// completes it once space frees; every row is still there.
func TestSmallFS_RestartOnFullDisk(t *testing.T) {
	dir := smallFS(t)
	ctx := context.Background()
	clock := &fakeClock{}
	clock.Set(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	open := func(mon *diskspace.Monitor) *segments.Manager {
		t.Helper()
		m, err := segments.New(segments.Options{
			DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB", CheckpointBytes: 1 << 30,
			Catalog: cat, Now: clock.Now, Disk: mon,
		})
		if err != nil {
			t.Fatal(err)
		}
		if mon != nil {
			mon.SetSegments(m)
		}
		return m
	}
	mgr := open(nil)
	rnd := rand.New(rand.NewPCG(5, 6))
	const n = 20000
	for i := 0; i < n; i += 1000 {
		if err := mgr.Flush(ctx, randomEvents(rnd, 1000, i, time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC))); err != nil {
			t.Fatal(err)
		}
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	// The row goes, so recovery has a catalog write to make.
	if err := cat.DeleteSegment(ctx, w13); err != nil {
		t.Fatal(err)
	}

	filler := fillTo(t, filepath.Dir(dir), 0)
	mon := smallMonitor(t, dir, clock)
	mgr = open(mon)
	t.Cleanup(func() { _ = mgr.Close() })
	rec, err := mgr.Recover(ctx)
	if err != nil {
		t.Fatalf("recovery on a full disk failed: %v", err)
	}
	t.Logf("recovery on a full disk: deferred %d, open pending %v", rec.Deferred, rec.OpenPending)
	if rec.Deferred > 0 && mon.Sample().Level != diskspace.LevelFlood {
		t.Fatal("deferred recovery writes did not pause ingest")
	}

	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	mon.Sample()
	mgr.Kick()
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if d := mgr.Deferred(); d != 0 {
		t.Fatalf("%d deferred actions left", d)
	}
	if _, err := cat.GetSegment(ctx, w13); err != nil {
		t.Fatalf("the window's row was not written once space freed: %v", err)
	}
	rows, open2, err := mgr.QueryActive(ctx, w13, "SELECT count(*) FROM events")
	if err != nil || !open2 {
		t.Fatalf("query: %v %v", open2, err)
	}
	defer rows.Close()
	var got int64
	rows.Next()
	_ = rows.Scan(&got)
	if got != n {
		t.Fatalf("%d rows after the restart, want %d", got, n)
	}
}
