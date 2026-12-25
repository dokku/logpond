package duckdb_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #297: how the read gate behaves around a release.

// openRelease opens a file-backed connection with a few rows and one
// pooled reader connection.
func openRelease(t *testing.T) *duckdb.Connection {
	t.Helper()
	c, _, _ := openTwoFile(t, nil, nil)
	mustInsert(t, c, wide("a", 50, 0))
	if _, err := limitReads[0].read(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	return c
}

// readHooks are the seams that hold each read inside the read gate,
// before its statement, in limitReads' order.
var readHooks = []func(func()) func(){
	duckdb.SetQueryAttemptHook,
	duckdb.SetCountReadHook,
	duckdb.SetQueryReadHook,
}

type readResult struct {
	v   string
	err error
}

// heldGateRead is a read held inside the gate until let is called;
// done gets its result.
type heldGateRead struct {
	let  func()
	done chan readResult
}

// holdRead starts read i of limitReads on c and returns once it is held
// inside the gate.
func holdRead(t *testing.T, c *duckdb.Connection, i int) heldGateRead {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(readHooks[i](func() {
		once.Do(func() {
			close(entered)
			<-release
		})
	}))
	h := heldGateRead{done: make(chan readResult, 1)}
	var letOnce sync.Once
	h.let = func() { letOnce.Do(func() { close(release) }) }
	t.Cleanup(h.let)
	go func() {
		v, err := limitReads[i].read(context.Background(), c)
		h.done <- readResult{v, err}
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the read never started")
	}
	return h
}

// countEvictions sets evictHook to count the evictions that reach it.
func countEvictions(t *testing.T) *atomic.Int32 {
	var n atomic.Int32
	t.Cleanup(duckdb.SetEvictHook(func() { n.Add(1) }))
	return &n
}

func releaseAsync(c *duckdb.Connection) chan error {
	ch := make(chan error, 1)
	go func() { ch <- c.ReleaseMemory(context.Background(), "64MB") }()
	return ch
}

func waitGateHeld(t *testing.T, c *duckdb.Connection) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !duckdb.GateHeld(c) {
		if time.Now().After(deadline) {
			t.Fatal("the release never started waiting for reads")
		}
		time.Sleep(time.Millisecond)
	}
}

// The issue's failure: a sort that needs more than 1MB ran out of
// memory beside the eviction.
func TestRelease_HeavyReadBesideTheEviction(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	for i := 0; i < 5; i++ {
		mustInsert(t, c, wide("a", 1000, time.Duration(i)*time.Second))
	}
	if _, err := limitReads[0].read(ctx, c); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer duckdb.SetEvictHook(func() { once.Do(func() { close(entered); <-release }) })()
	relErr := releaseAsync(c)
	<-entered
	got := make(chan error, 1)
	go func() {
		rows, err := c.Query(ctx, "SELECT rest FROM events ORDER BY rest DESC")
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		got <- err
	}()
	time.Sleep(200 * time.Millisecond)
	close(release)
	if err := <-got; err != nil {
		t.Errorf("a sort beside the release: %v", err)
	}
	if err := <-relErr; err != nil {
		t.Fatal(err)
	}
}

// A read running inside the gate keeps the release from evicting until
// it ends; then the release evicts.
func TestRelease_WaitsForARunningRead(t *testing.T) {
	for i, r := range limitReads {
		t.Run(r.name, func(t *testing.T) {
			c := openRelease(t)
			h := holdRead(t, c, i)
			evicted := countEvictions(t)
			relErr := releaseAsync(c)
			// The release holds the gate and waits: the read is still
			// inside, so it cannot have evicted.
			waitGateHeld(t, c)
			if n := evicted.Load(); n != 0 {
				t.Fatalf("the release evicted %d times while a read ran", n)
			}
			h.let()
			select {
			case err := <-relErr:
				if err != nil {
					t.Fatalf("ReleaseMemory: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the release did not evict once the read ended")
			}
			if n := evicted.Load(); n != 1 {
				t.Errorf("evictions = %d, want 1", n)
			}
			if res := <-h.done; res.err != nil || res.v == evictionLimit {
				t.Errorf("the held read = %q, %v", res.v, res.err)
			}
		})
	}
}

// Past the bound the release only caps the limit; a cap that fails
// leaves the stored limit as it was.
func TestRelease_SkipsTheEvictionPastTheBound(t *testing.T) {
	defer duckdb.SetReleaseReadWait(100 * time.Millisecond)()
	t.Run("capped", func(t *testing.T) {
		c := openRelease(t)
		h := holdRead(t, c, 1)
		evicted := countEvictions(t)
		err := c.ReleaseMemory(context.Background(), "64MB")
		if !errors.Is(err, duckdb.ErrEvictionSkipped) {
			t.Fatalf("ReleaseMemory = %v, want ErrEvictionSkipped", err)
		}
		if n := evicted.Load(); n != 0 {
			t.Errorf("evictions = %d, want 0", n)
		}
		if got := c.MemoryLimit(); got != "64MB" {
			t.Errorf("MemoryLimit = %q, want 64MB", got)
		}
		// The gate is open again while the slow read still runs.
		if v, err := limitReads[0].read(context.Background(), c); err != nil || v == evictionLimit {
			t.Errorf("a read after the release = %q, %v", v, err)
		}
		h.let()
		if res := <-h.done; res.err != nil {
			t.Errorf("the held read: %v", res.err)
		}
	})
	t.Run("cap fails", func(t *testing.T) {
		c := openRelease(t)
		h := holdRead(t, c, 1)
		defer duckdb.SetCapSetHook(func() error { return errors.New("could not free up enough memory") })()
		err := c.ReleaseMemory(context.Background(), "64MB")
		if err == nil || errors.Is(err, duckdb.ErrEvictionSkipped) {
			t.Fatalf("ReleaseMemory = %v, want the cap's error", err)
		}
		if got := c.MemoryLimit(); got != "128MB" {
			t.Errorf("MemoryLimit = %q after a failed cap, want 128MB", got)
		}
		h.let()
		<-h.done
	})
}

// A read waiting at the gate gives up when its context ends.
func TestRelease_GateWaitHonorsContext(t *testing.T) {
	for _, r := range limitReads {
		t.Run(r.name, func(t *testing.T) {
			c := openRelease(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			defer duckdb.SetEvictHook(func() { once.Do(func() { close(entered); <-release }) })()
			relErr := releaseAsync(c)
			<-entered
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			_, err := r.read(ctx, c)
			cancel()
			close(release)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("a read at the held gate = %v, want DeadlineExceeded", err)
			}
			if err := <-relErr; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Freeze during the release's wait: the release gives up the eviction
// with ErrFrozen. A read on the frozen writer is refused at once rather
// than left at the eviction's gate (#209), and reads run after Thaw.
func TestRelease_FreezeDuringTheWait(t *testing.T) {
	c := openRelease(t)
	h := holdRead(t, c, 1)
	evicted := countEvictions(t)
	relErr := releaseAsync(c)
	waitGateHeld(t, c)
	frozen := make(chan error, 1)
	go func() { frozen <- c.Freeze(context.Background()) }()
	select {
	case err := <-frozen:
		t.Fatalf("Freeze returned (%v) while the release ran", err)
	case <-time.After(200 * time.Millisecond):
	}
	h.let()
	if err := <-relErr; !errors.Is(err, duckdb.ErrFrozen) {
		t.Errorf("ReleaseMemory = %v, want ErrFrozen", err)
	}
	if err := <-frozen; err != nil {
		t.Fatal(err)
	}
	if n := evicted.Load(); n != 0 {
		t.Errorf("evictions = %d, want 0", n)
	}
	if _, err := limitReads[0].read(context.Background(), c); !errors.Is(err, duckdb.ErrFrozenRead) {
		t.Errorf("a read on the frozen writer = %v, want ErrFrozenRead", err)
	}
	c.Thaw()
	if v, err := limitReads[0].read(context.Background(), c); err != nil || v == evictionLimit {
		t.Errorf("a read after Thaw = %q, %v", v, err)
	}
}

// Close during the release's wait ends the release at once, with no
// eviction; Close itself returns once the read lets its connection go.
func TestRelease_CloseDuringTheWait(t *testing.T) {
	c := openRelease(t)
	h := holdRead(t, c, 1)
	evicted := countEvictions(t)
	relErr := releaseAsync(c)
	waitGateHeld(t, c)
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-relErr:
		if !errors.Is(err, duckdb.ErrClosedForTest) {
			t.Errorf("ReleaseMemory = %v, want the closed error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the release did not end when Close started")
	}
	if n := evicted.Load(); n != 0 {
		t.Errorf("evictions = %d, want 0", n)
	}
	h.let()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return once the read ended")
	}
	<-h.done
}

// Open Query results hold no place in the gate, so they don't hold up
// the release.
func TestRelease_OpenRowsDoNotHoldTheRelease(t *testing.T) {
	c := openRelease(t)
	rows, err := c.Query(context.Background(), "SELECT current_setting('memory_limit')::VARCHAR")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	evicted := countEvictions(t)
	select {
	case err := <-releaseAsync(c):
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the release waited for open rows")
	}
	if n := evicted.Load(); n != 1 {
		t.Errorf("evictions = %d, want 1", n)
	}
}

// Every reader connection is held by an open result and one more Query
// waits for a connection: it is not yet a running read, so the release
// evicts at once rather than wait out the bound.
func TestRelease_PoolFullOfOpenRows(t *testing.T) {
	ctx := context.Background()
	c := openRelease(t)
	var open []*sql.Rows
	for i := 0; i < 3; i++ {
		rows, err := c.Query(ctx, "SELECT current_setting('memory_limit')::VARCHAR")
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, rows)
	}
	closeAll := func() {
		for _, r := range open {
			_ = r.Close()
		}
	}
	t.Cleanup(closeAll)
	got := make(chan readResult, 1)
	go func() {
		v, err := limitReads[0].read(ctx, c)
		got <- readResult{v, err}
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case res := <-got:
		t.Fatalf("a fourth read ran with the pool full: %+v", res)
	default:
	}
	evicted := countEvictions(t)
	select {
	case err := <-releaseAsync(c):
		if err != nil {
			t.Fatalf("ReleaseMemory = %v, want it to evict", err)
		}
	case <-time.After(3 * time.Second): // well under the 5s bound
		t.Fatal("the release waited for a read that held no connection")
	}
	if n := evicted.Load(); n != 1 {
		t.Errorf("evictions = %d, want 1", n)
	}
	closeAll()
	if res := <-got; res.err != nil || res.v == evictionLimit {
		t.Errorf("the fourth read = %q, %v", res.v, res.err)
	}
}

// Pinned reads waiting at the held gate with connections, and a Query
// waiting for one, don't keep the release from evicting once the read
// it waits for ends.
func TestRelease_PinnedReadsAtTheGateDoNotDeadlock(t *testing.T) {
	ctx := context.Background()
	c := openRelease(t)
	h := holdRead(t, c, 0)
	evicted := countEvictions(t)
	relErr := releaseAsync(c)
	waitGateHeld(t, c)
	results := make(chan readResult, 3)
	for _, i := range []int{1, 2, 0} {
		go func(i int) {
			v, err := limitReads[i].read(ctx, c)
			results <- readResult{v, err}
		}(i)
	}
	time.Sleep(100 * time.Millisecond)
	h.let()
	select {
	case err := <-relErr:
		if err != nil {
			t.Fatalf("ReleaseMemory = %v, want it to evict", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the release did not evict once the running read ended")
	}
	if n := evicted.Load(); n != 1 {
		t.Errorf("evictions = %d, want 1", n)
	}
	for i := 0; i < 3; i++ {
		if res := <-results; res.err != nil || res.v == evictionLimit {
			t.Errorf("a read at the gate = %q, %v", res.v, res.err)
		}
	}
	if res := <-h.done; res.err != nil {
		t.Errorf("the held read: %v", res.err)
	}
}
