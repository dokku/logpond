//go:build measure200

package duckdb

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/fillerwords"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	duckdbdriver "github.com/marcboeker/go-duckdb/v2"
)

// TestWriterMeasure200 measures where the ingest writer's core goes
// (#200): it feeds pre-extracted loadgen-shaped events to an open
// segment's file-backed Connection as fast as it takes them, in batches
// like the flusher's, and reports events/s, the process's CPU and, in
// the phase mode, how long each step of a store takes.
//
//	go test -tags measure200 ./internal/storage/duckdb -run WriterMeasure200 -v \
//	  -m200-size 4096 -m200-events 60000 -m200-mode real -m200-dir /some/dir
var (
	m200Size   = flag.Int("m200-size", 4096, "event line bytes")
	m200Events = flag.Int("m200-events", 60000, "events to store")
	m200Batch  = flag.Int("m200-batch", 1000, "events per flush")
	m200Mode   = flag.String("m200-mode", "real", "real, phase, or par")
	m200Par    = flag.Int("m200-par", 2, "connections in par mode")
	m200Dir    = flag.String("m200-dir", "", "folder for the segment (temp when empty)")
	m200CPUs   = flag.Float64("m200-cpus", 4, "host CPUs the limits derive from")
	m200Thr    = flag.Int("m200-threads", 0, "SET threads on the instance after opening (0 leaves it)")
)

func m200Events_(t *testing.T, n, size int) []ingest.Event {
	rng := rand.New(rand.NewPCG(1, 2))
	words := fillerwords.Vocabulary(rng)
	ex := ingest.NewExtractor(ingest.SourceSpec{Name: "default", Extract: map[string][]string{
		"timestamp": {"timestamp"}, "level": {"level"}, "message": {"message"},
		"service": {"service"}, "host": {"host"},
	}})
	now := time.Now().UTC()
	out := make([]ingest.Event, 0, n)
	var buf bytes.Buffer
	for i := 0; i < n; i++ {
		buf.Reset()
		buf.WriteString(`{"timestamp":"`)
		buf.WriteString(now.Add(time.Duration(i) * time.Microsecond).Format(time.RFC3339Nano))
		buf.WriteString(`","service":"svc-0`)
		buf.WriteString(strconv.Itoa(i % 8))
		buf.WriteString(`","level":"info","host":"loadgen-1","message":"loadgen seq=`)
		buf.WriteString(strconv.Itoa(i))
		buf.WriteString(` filler=`)
		tail := `","user_id":` + strconv.Itoa(rng.IntN(10000)) + `,"duration_ms":` + strconv.Itoa(rng.IntN(5000)) + `}`
		fill := max(size-buf.Len()-len(tail), 0)
		fillerwords.Write(&buf, words, rng, fill)
		buf.WriteString(tail)
		ev, err := ex.Extract(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		ev.Source = "default"
		out = append(out, ev)
	}
	return out
}

func cpuNow() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

type m200Obs struct {
	n     atomic.Int64
	total atomic.Int64
	waits atomic.Int64
	waitd atomic.Int64
}

func (o *m200Obs) ObserveCheckpoint(_ string, _ int64, d time.Duration, _ error) {
	o.n.Add(1)
	o.total.Add(int64(d))
}
func (o *m200Obs) ObserveCheckpointWait(d time.Duration)         { o.waits.Add(1); o.waitd.Add(int64(d)) }
func (o *m200Obs) ObserveOverCap(string, int64, bool, error)     {}
func (o *m200Obs) ObserveHeldReads(int, []string, time.Duration) {}

func TestWriterMeasure200(t *testing.T) {
	size := int64(*m200Size)
	r := limits.Derive(limits.Load{EventSize: size, Rate: 1000}, limits.Overrides{}, limits.GoMem{},
		limits.Host{MemoryBytes: 8 << 30, CPUs: *m200CPUs}, limits.PRD86)
	dir := *m200Dir
	if dir == "" {
		dir = t.TempDir()
	} else {
		dir = filepath.Join(dir, fmt.Sprintf("m200-%d", time.Now().UnixNano()))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
	}
	t.Logf("limits: open=%s rowgroup=%d checkpoint=%d maxthreads=%d", r.OpenLimit, r.RowGroupRows, r.Checkpoint.Bytes, limits.MaxThreads(r.Host.CPUs))
	events := m200Events_(t, *m200Events, int(size))
	t.Logf("generated %d events of %d bytes", len(events), size)
	obs := &m200Obs{}
	ctx := context.Background()
	c, err := OpenWith(ctx, filepath.Join(dir, "seg.duckdb"), OpenOptions{
		MemoryLimit: r.OpenLimit, RowGroupSize: r.RowGroupRows, CheckpointBytes: r.Checkpoint.Bytes,
		EventSize: size, MaxThreads: limits.MaxThreads(r.Host.CPUs), Observer: obs,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if *m200Thr > 0 {
		if _, err := c.conn.ExecContext(ctx, "SET threads="+strconv.Itoa(*m200Thr)); err != nil {
			t.Fatal(err)
		}
	}
	var thr int
	_ = c.conn.QueryRowContext(ctx, "SELECT current_setting('threads')").Scan(&thr)
	t.Logf("threads=%d", thr)

	var ph phaseTimes
	cpu0, wall0 := cpuNow(), time.Now()
	switch *m200Mode {
	case "real":
		for i := 0; i < len(events); i += *m200Batch {
			if err := c.InsertBatch(ctx, events[i:min(i+*m200Batch, len(events))]); err != nil {
				t.Fatal(err)
			}
		}
	case "phase":
		for i := 0; i < len(events); i += *m200Batch {
			if err := c.insertPhased(ctx, events[i:min(i+*m200Batch, len(events))], &ph); err != nil {
				t.Fatal(err)
			}
		}
	case "par":
		conns := make([]*parConn, *m200Par)
		conns[0] = &parConn{conn: c.conn}
		for i := 1; i < len(conns); i++ {
			pc, err := c.newParConn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			conns[i] = pc
		}
		defer func() {
			for _, pc := range conns[1:] {
				_ = pc.conn.Close()
			}
		}()
		for i := 0; i < len(events); i += *m200Batch {
			if err := c.insertPar(ctx, events[i:min(i+*m200Batch, len(events))], conns, &ph); err != nil {
				t.Fatal(err)
			}
		}
	}
	wall, cpu := time.Since(wall0), cpuNow()-cpu0
	t.Logf("mode=%s events=%d wall=%s rate=%.0f/s cpu=%s cores=%.2f MB/s=%.1f",
		*m200Mode, len(events), wall.Round(time.Millisecond), float64(len(events))/wall.Seconds(), cpu.Round(time.Millisecond),
		cpu.Seconds()/wall.Seconds(), float64(len(events))*float64(size)/1e6/wall.Seconds())
	t.Logf("checkpoints=%d total=%s waits=%d waited=%s", obs.n.Load(), time.Duration(obs.total.Load()).Round(time.Millisecond),
		obs.waits.Load(), time.Duration(obs.waitd.Load()).Round(time.Millisecond))
	if *m200Mode != "real" {
		t.Logf("phases: prep=%s append=%s close=%s commit=%s commit_cpu=%s lockwait=%s", ph.prep.Round(time.Millisecond), ph.append.Round(time.Millisecond),
			ph.close.Round(time.Millisecond), ph.commit.Round(time.Millisecond), ph.commitCPU.Round(time.Millisecond), ph.lock.Round(time.Millisecond))
	}
}

type phaseTimes struct {
	prep, append, close, commit, lock time.Duration
	commitCPU                         time.Duration
}

type prepped struct {
	ts                  time.Time
	svc, lvl, msg, host any
	src, attrs, raw     string
}

func prep(events []ingest.Event) []prepped {
	out := make([]prepped, len(events))
	for i := range events {
		ev := &events[i]
		out[i] = prepped{ev.Timestamp.UTC(), nullableString(ev.Service), nullableString(ev.Level), nullableString(ev.Message),
			nullableString(ev.Host), ev.Source, ingest.EncodeAttributes(ev.Attributes), ev.RawLine()}
	}
	return out
}

// insertPhased is insertFile without the WAL cap wait, timing each step.
func (c *Connection) insertPhased(ctx context.Context, events []ingest.Event, ph *phaseTimes) error {
	t0 := time.Now()
	rows := prep(events)
	t1 := time.Now()
	ph.prep += t1.Sub(t0)
	c.mu.Lock()
	defer c.mu.Unlock()
	ph.lock += time.Since(t1)
	cat := catalogs[c.ck.cur]
	if _, err := c.conn.ExecContext(ctx, "BEGIN TRANSACTION"); err != nil {
		return err
	}
	a, err := c.newAppender(cat)
	if err != nil {
		return err
	}
	t2 := time.Now()
	for i := range rows {
		p := &rows[i]
		if err := a.AppendRow(p.ts, p.svc, p.lvl, p.msg, p.host, p.src, p.attrs, p.raw, nil, nil, nil, nil, nil); err != nil {
			return err
		}
	}
	t3 := time.Now()
	ph.append += t3.Sub(t2)
	if err := a.Close(); err != nil {
		return err
	}
	t4 := time.Now()
	ph.close += t4.Sub(t3)
	runtime.LockOSThread()
	cpu0 := threadCPU()
	_, err = c.conn.ExecContext(ctx, "COMMIT")
	ph.commitCPU += threadCPU() - cpu0
	runtime.UnlockOSThread()
	if err != nil {
		return err
	}
	ph.commit += time.Since(t4)
	c.maybeStartLocked()
	return nil
}

type parConn struct {
	conn *sql.Conn
}

func (c *Connection) newParConn(ctx context.Context) (*parConn, error) {
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &parConn{conn: conn}, nil
}

func appenderOn(conn *sql.Conn, cat string) (*duckdbdriver.Appender, error) {
	var a *duckdbdriver.Appender
	err := conn.Raw(func(dc any) error {
		var err error
		a, err = duckdbdriver.NewAppender(dc.(driver.Conn), cat, "main", "events")
		return err
	})
	return a, err
}

// insertPar splits events into len(conns) contiguous chunks, appends
// each in its own transaction on its own connection at once, then
// commits them in order (#200 design B).
func (c *Connection) insertPar(ctx context.Context, events []ingest.Event, conns []*parConn, ph *phaseTimes) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cat := catalogs[c.ck.cur]
	k := len(conns)
	per := (len(events) + k - 1) / k
	errs := make([]error, k)
	t0 := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < k; i++ {
		lo, hi := i*per, min((i+1)*per, len(events))
		if lo >= hi {
			continue
		}
		wg.Add(1)
		go func(i int, chunk []ingest.Event) {
			defer wg.Done()
			conn := conns[i].conn
			if _, err := conn.ExecContext(ctx, "BEGIN TRANSACTION"); err != nil {
				errs[i] = err
				return
			}
			a, err := appenderOn(conn, cat)
			if err != nil {
				errs[i] = err
				return
			}
			for j := range chunk {
				ev := &chunk[j]
				if err := a.AppendRow(ev.Timestamp.UTC(), nullableString(ev.Service), nullableString(ev.Level), nullableString(ev.Message),
					nullableString(ev.Host), ev.Source, ingest.EncodeAttributes(ev.Attributes), ev.RawLine(), nil, nil, nil, nil, nil); err != nil {
					errs[i] = err
					return
				}
			}
			errs[i] = a.Close()
		}(i, events[lo:hi])
	}
	wg.Wait()
	t1 := time.Now()
	ph.append += t1.Sub(t0)
	for i := 0; i < k; i++ {
		if errs[i] != nil {
			for j := i; j < k; j++ {
				if j*per < len(events) {
					_, _ = conns[j].conn.ExecContext(context.Background(), "ROLLBACK")
				}
			}
			return errs[i]
		}
		if i*per >= len(events) {
			continue
		}
		if _, err := conns[i].conn.ExecContext(ctx, "COMMIT"); err != nil {
			return err
		}
	}
	ph.commit += time.Since(t1)
	c.maybeStartLocked()
	return nil
}
