package segments_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuf) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

// #144: a seal that reaches its spill cap (a real DuckDB error from a
// tiny max_temp_directory_size) is retried once at the open limit when
// that is higher, after a reopen that removed the first attempt's spill,
// with the cap a fresh seal gets; and not retried when it isn't higher.
func TestSeal_TempCapRetriedAtOpenLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("writes ~50MB of events")
	}
	for _, tc := range []struct {
		name, open string
		retried    bool
	}{
		{"higher open limit", "512MB", true},
		{"same limit", "16MB", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newDiskEnv(t, 50*gib)
			_ = e.mgr.Close()
			logs := &lockedBuf{}
			mgr, err := segments.New(segments.Options{
				DataDir: e.dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: tc.open, SealMemoryLimit: "16MB",
				Catalog: e.cat, Now: e.clock.Now, Disk: e.mon, DiskObserver: e.obs,
				Logger: slog.New(slog.NewTextHandler(logs, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = mgr.Close() })
			e.mon.SetSegments(mgr)
			e.mgr = mgr

			spill := filepath.Join(e.dir, "segments", "active", w13+".duckdb.tmp")
			var mu sync.Mutex
			var caps []int64
			var spillAtRetry bool
			var fresh int64
			segments.SetDiskHooks(mgr, segments.DiskHooks{TempCap: func(id string, c int64) int64 {
				mu.Lock()
				defer mu.Unlock()
				caps = append(caps, c)
				// A marker in the first attempt's spill folder shows whether
				// the folder was removed before the retry; the reopened
				// instance may spill again while it replays the WAL.
				marker := filepath.Join(spill, "first-attempt")
				if len(caps) == 1 {
					_ = os.MkdirAll(spill, 0o755)
					_ = os.WriteFile(marker, nil, 0o644)
					return 1 << 20
				}
				if _, err := os.Stat(marker); err == nil {
					spillAtRetry = true
				}
				// What a fresh seal of the segment as it is now gets.
				fresh = e.mon.TempCap(duckdb.FileBytesAt(filepath.Join(e.dir, "segments", "active", w13+".duckdb")).Files)
				return c
			}})

			// Random-looking text DuckDB cannot compress, so the seal's sort
			// must spill under the seal limit.
			rnd := rand.New(rand.NewPCG(1, 2))
			pad := func() string {
				b := make([]byte, 300)
				for i := range b {
					b[i] = byte('a' + rnd.IntN(26))
				}
				return string(b)
			}
			for b := 0; b < 10; b++ {
				evs := make([]ingest.Event, 5000)
				for i := range evs {
					n := b*5000 + i
					p := pad()
					evs[i] = ingest.Event{Timestamp: time.Date(2026, 5, 12, 13, 59, 0, 0, time.UTC).Add(-time.Duration(n) * time.Millisecond),
						Source: "default", Attributes: map[string]any{"pad": p, "n": n}, Rest: fmt.Sprintf("r%d-%s", n, p)}
				}
				if err := mgr.Flush(context.Background(), evs); err != nil {
					t.Fatal(err)
				}
			}
			e.clock.Set(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
			_, _ = mgr.SealOnce(context.Background())

			mu.Lock()
			defer mu.Unlock()
			if !tc.retried {
				if len(caps) != 1 {
					t.Fatalf("cap set %d times, want once with no retry", len(caps))
				}
				if _, err := os.Stat(parquet13(e.dir)); err == nil {
					t.Fatal("sealed under a cap it cannot fit")
				}
				if st := segments.StateOf(mgr); fmt.Sprint(st.Active) != "["+w13+"]" {
					t.Fatalf("segment not back in active: %+v", st)
				}
				return
			}
			if !strings.Contains(logs.String(), "reached its spill cap") {
				t.Fatalf("no spill-cap retry logged:\n%s", logs.String())
			}
			if len(caps) != 2 || caps[1] != fresh {
				t.Fatalf("caps %v, want the retry's cap equal to a fresh seal's (%d)", caps, fresh)
			}
			if spillAtRetry {
				t.Fatal("the first attempt's spill was still there at the retry")
			}
			if n := parquetCount(t, parquet13(e.dir)); n != 50000 {
				t.Fatalf("sealed %d rows, want 50000", n)
			}
		})
	}
}
