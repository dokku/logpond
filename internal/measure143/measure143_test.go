//go:build measure143

package measure143

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/fillerwords"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

var (
	flagDir      = flag.String("m143-dir", "", "directory to build in; the test is skipped without it")
	flagSize     = flag.Int("m143-size", 1024, "bytes of each event line")
	flagRows     = flag.Int64("m143-rows", 100000, "events to store")
	flagLayout   = flag.String("m143-layout", "split", "split, whole, raw, message or preview")
	flagWALBytes = flag.Int64("m143-wal-bytes", 48<<20, "event bytes written to the WAL probe")
	flagPreview  = flag.Int("m143-preview", 4096, "preview bytes kept in the segment by the preview layout")
	flagOver     = flag.Int("m143-threshold", 16<<10, "the preview layout moves lines longer than this out of the segment")
	flagBatch    = flag.Int("m143-batch", 500, "events per InsertBatch")
	flagOut      = flag.String("m143-out", "", "file to append the JSON result to")
)

// result is one run's figures. Bytes are bytes on disk; CPU is the
// process's user and system time while the step ran.
type result struct {
	Layout        string  `json:"layout"`
	LineBytes     int     `json:"line_bytes"`
	Rows          int64   `json:"rows"`
	EventBytes    int64   `json:"event_bytes"`
	RowGroupRows  int     `json:"row_group_rows"`
	OpenLimit     string  `json:"open_limit"`
	SealLimit     string  `json:"seal_limit"`
	Checkpoint    int64   `json:"checkpoint_bytes"`
	WALProbeBytes int64   `json:"wal_probe_event_bytes"`
	WALBytes      int64   `json:"wal_bytes"`
	WALPerByte    float64 `json:"wal_per_event_byte"`
	ActiveBytes   int64   `json:"active_bytes"`
	ActivePerByte float64 `json:"active_per_event_byte"`
	InsertPeak    int64   `json:"insert_dir_peak_bytes"`
	InsertWallS   float64 `json:"insert_wall_s"`
	InsertCPUS    float64 `json:"insert_cpu_s"`
	CheckpointS   float64 `json:"final_checkpoint_wall_s"`
	SealWallS     float64 `json:"seal_wall_s"`
	SealCPUS      float64 `json:"seal_cpu_s"`
	SealPeak      int64   `json:"seal_dir_peak_bytes"`
	SealSpillPeak int64   `json:"seal_spill_peak_bytes"`
	ParquetBytes  int64   `json:"parquet_bytes"`
	ParquetPerB   float64 `json:"parquet_per_event_byte"`
	RowGroups     int64   `json:"parquet_row_groups"`
	Columns       []col   `json:"parquet_columns"`
	BlobBytes     int64   `json:"blob_bytes"`
	BlobRawBytes  int64   `json:"blob_uncompressed_bytes"`
	BlobRows      int64   `json:"blob_rows"`
	MaxRSSMiB     float64 `json:"max_rss_mib"`
}

type col struct {
	Name         string `json:"name"`
	Compressed   int64  `json:"compressed"`
	Uncompressed int64  `json:"uncompressed"`
}

// generator writes lines in cmd/loadgen's shape with random-word
// filler, padded so every line is exactly size bytes.
type generator struct {
	rng   *rand.Rand
	words [][]byte
	size  int
	buf   []byte
	wbuf  bytes.Buffer
}

func newGenerator(size int) *generator {
	r := rand.New(rand.NewPCG(143, 143^0x9E3779B97F4A7C15))
	return &generator{rng: r, words: fillerwords.Vocabulary(r), size: size}
}

var levels = []string{"info", "info", "info", "warn", "error", "debug"}

func (g *generator) line(ts time.Time, seq int64) []byte {
	b := g.buf[:0]
	b = append(b, `{"timestamp":"`...)
	b = ts.UTC().AppendFormat(b, "2006-01-02T15:04:05.000000Z")
	b = append(b, `","service":"svc-`...)
	b = strconv.AppendInt(b, int64(g.rng.IntN(8)), 10)
	b = append(b, `","level":"`...)
	b = append(b, levels[g.rng.IntN(len(levels))]...)
	b = append(b, `","host":"measure143","message":"loadgen seq=`...)
	b = strconv.AppendInt(b, seq, 10)
	b = append(b, ` filler=`...)
	tail := `","user_id":` + strconv.Itoa(1000+g.rng.IntN(9000)) + `,"duration_ms":` + strconv.Itoa(1000+g.rng.IntN(4000)) + `}`
	n := g.size - len(b) - len(tail)
	if n < 1 {
		n = 1
	}
	g.wbuf.Reset()
	fillerwords.Write(&g.wbuf, g.words, g.rng, n)
	b = append(b, g.wbuf.Bytes()...)
	b = append(b, tail...)
	g.buf = b
	return b
}

// blob is the file the preview layout writes bodies to: the raw lines,
// one after another, as one zstd stream at level 1.
type blob struct {
	f    *os.File
	bw   *bufio.Writer
	zw   *zstd.Encoder
	raw  int64
	rows int64
}

func newBlob(path string) (*blob, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	zw, err := zstd.NewWriter(bw, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	return &blob{f: f, bw: bw, zw: zw}, nil
}

func (b *blob) add(line string) (off int64, err error) {
	off = b.raw
	_, err = b.zw.Write([]byte(line))
	b.raw += int64(len(line))
	b.rows++
	return off, err
}

func (b *blob) close() error {
	if err := b.zw.Close(); err != nil {
		return err
	}
	if err := b.bw.Flush(); err != nil {
		return err
	}
	if err := b.f.Sync(); err != nil {
		return err
	}
	return b.f.Close()
}

// shape turns an extracted event into the layout's row.
func shape(ev *ingest.Event, layout string, bl *blob) error {
	switch layout {
	case "split":
		// The layout Logpond writes (#394): the message stored once.
	case "whole":
		// Every event keeps its whole line beside its message, as before
		// #394.
		*ev = ev.WholeLine()
	case "raw":
		// The message is read back out of the line.
		*ev = ev.WholeLine()
		ev.Message = ""
	case "message":
		// The line is rebuilt from the columns.
		ev.Rest, ev.MessageAt = "", 0
	case "preview":
		line := ev.RawLine()
		if len(line) <= *flagOver {
			return nil
		}
		off, err := bl.add(line)
		if err != nil {
			return err
		}
		n := len(line)
		if len(ev.Message) > *flagPreview {
			ev.Message = ev.Message[:*flagPreview]
		}
		ev.Rest, ev.MessageAt = `{"logpond_body":{"offset":`+strconv.FormatInt(off, 10)+`,"bytes":`+strconv.Itoa(n)+`}}`, 0
	default:
		return fmt.Errorf("unknown layout %q", layout)
	}
	return nil
}

func cpuNow() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func maxRSSMiB() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	v := float64(ru.Maxrss)
	if runtime.GOOS == "linux" {
		v *= 1024 // Linux reports KB, macOS bytes.
	}
	return v / (1 << 20)
}

func dirBytes(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			n += info.Size()
		}
		return nil
	})
	return n
}

func fileBytes(path string) int64 {
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return st.Size()
}

// sampler tracks the largest size its directories reach.
type sampler struct {
	mu    sync.Mutex
	dirs  []string
	peaks []int64
	stop  chan struct{}
	done  chan struct{}
}

func sample(dirs ...string) *sampler {
	s := &sampler{dirs: dirs, peaks: make([]int64, len(dirs)), stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			s.read()
			select {
			case <-s.stop:
				s.read()
				return
			case <-t.C:
			}
		}
	}()
	return s
}

func (s *sampler) read() {
	for i, d := range s.dirs {
		n := dirBytes(d)
		s.mu.Lock()
		if n > s.peaks[i] {
			s.peaks[i] = n
		}
		s.mu.Unlock()
	}
}

func (s *sampler) end() []int64 {
	close(s.stop)
	<-s.done
	return s.peaks
}

func TestMeasure143(t *testing.T) {
	if *flagDir == "" {
		t.Skip("set -m143-dir to run")
	}
	ctx := context.Background()
	size, rows, layout := *flagSize, *flagRows, *flagLayout
	lim := limits.Derive(limits.Load{EventSize: int64(size), Rate: 1000}, limits.Overrides{}, limits.GoMem{}, limits.Host{}, limits.PRD86)
	res := result{
		Layout: layout, LineBytes: size, Rows: rows,
		RowGroupRows: lim.RowGroupRows, OpenLimit: lim.OpenLimit, SealLimit: lim.SealLimit, Checkpoint: lim.Checkpoint.Bytes,
	}

	root := filepath.Join(*flagDir, fmt.Sprintf("m143-%d-%s", size, layout))
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)

	src := config.Defaults().Sources[0]
	ex := ingest.NewExtractor(ingest.SourceFromConfig("measure143", src.Extract))
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	step := time.Hour / time.Duration(rows)
	if step > time.Millisecond {
		step = time.Millisecond
	}

	// fill stores rows [0, n) (or until the event bytes reach
	// stopBytes) and returns the event bytes, and the wall and CPU time
	// spent inside InsertBatch.
	fill := func(conn *duckdb.Connection, n, stopBytes int64, bl *blob) (int64, time.Duration, time.Duration) {
		gen := newGenerator(size)
		events := make([]ingest.Event, 0, *flagBatch)
		var written, eventBytes int64
		var wall, cpu time.Duration
		for written < n && (stopBytes <= 0 || eventBytes < stopBytes) {
			events = events[:0]
			for i := 0; i < *flagBatch && written+int64(len(events)) < n; i++ {
				seq := written + int64(len(events))
				line := gen.line(start.Add(time.Duration(seq)*step), seq+1)
				ev, err := ex.Extract(line)
				if err != nil {
					t.Fatalf("extracting line %d: %v", seq, err)
				}
				eventBytes += int64(len(line))
				if err := shape(&ev, layout, bl); err != nil {
					t.Fatal(err)
				}
				events = append(events, ev)
			}
			w0, c0 := time.Now(), cpuNow()
			if err := conn.InsertBatch(ctx, events); err != nil {
				t.Fatalf("inserting at row %d: %v", written, err)
			}
			wall += time.Since(w0)
			cpu += cpuNow() - c0
			written += int64(len(events))
		}
		return eventBytes, wall, cpu
	}

	// The WAL probe: rows that never checkpoint, so the WAL holds every
	// byte written for them.
	probeDir := filepath.Join(root, "probe")
	if err := os.MkdirAll(probeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	probePath := filepath.Join(probeDir, "probe.duckdb")
	probe, err := duckdb.OpenWith(ctx, probePath, duckdb.OpenOptions{MemoryLimit: lim.OpenLimit, RowGroupSize: lim.RowGroupRows, CheckpointBytes: 1 << 50})
	if err != nil {
		t.Fatal(err)
	}
	var probeBlob *blob
	if layout == "preview" {
		if probeBlob, err = newBlob(filepath.Join(probeDir, "bodies.zst")); err != nil {
			t.Fatal(err)
		}
	}
	res.WALProbeBytes, _, _ = fill(probe, rows, *flagWALBytes, probeBlob)
	for _, p := range duckdb.FilePaths(probePath) {
		res.WALBytes += fileBytes(p + ".wal")
	}
	res.WALPerByte = float64(res.WALBytes) / float64(res.WALProbeBytes)
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(probeDir); err != nil {
		t.Fatal(err)
	}

	// The segment, written as Logpond writes one at this event size.
	segDir := filepath.Join(root, "seg")
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(segDir, "202601010000.duckdb")
	conn, err := duckdb.OpenWith(ctx, segPath, duckdb.OpenOptions{
		MemoryLimit: lim.OpenLimit, EventSize: int64(size), MaxThreads: 1,
		RowGroupSize: lim.RowGroupRows, CheckpointBytes: lim.Checkpoint.Bytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var bl *blob
	blobPath := filepath.Join(root, "bodies.zst")
	if layout == "preview" {
		if bl, err = newBlob(blobPath); err != nil {
			t.Fatal(err)
		}
	}
	sm := sample(segDir)
	var wall, cpu time.Duration
	res.EventBytes, wall, cpu = fill(conn, rows, 0, bl)
	res.InsertWallS, res.InsertCPUS = wall.Seconds(), cpu.Seconds()
	c0 := time.Now()
	if err := conn.CheckpointAll(ctx); err != nil {
		t.Fatalf("checkpointing: %v", err)
	}
	res.CheckpointS = time.Since(c0).Seconds()
	res.InsertPeak = sm.end()[0]
	for _, p := range duckdb.FilePaths(segPath) {
		res.ActiveBytes += fileBytes(p)
		if n := fileBytes(p + ".wal"); n > 0 {
			t.Logf("%s.wal still holds %d bytes after the checkpoint", p, n)
		}
	}
	res.ActivePerByte = float64(res.ActiveBytes) / float64(res.EventBytes)
	if bl != nil {
		if err := bl.close(); err != nil {
			t.Fatal(err)
		}
		res.BlobBytes, res.BlobRawBytes, res.BlobRows = fileBytes(blobPath), bl.raw, bl.rows
	}

	// The seal, at the derived seal limit on one thread.
	if err := conn.SetMemoryLimit(ctx, lim.SealLimit); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "segment.parquet")
	sm = sample(root, duckdb.SpillDir(segPath))
	w0, c1 := time.Now(), cpuNow()
	if _, err := conn.ExportParquetWith(ctx, out, duckdb.SealExportOptions{CopyThreads: 1}); err != nil {
		t.Fatalf("sealing: %v", err)
	}
	res.SealWallS, res.SealCPUS = time.Since(w0).Seconds(), (cpuNow() - c1).Seconds()
	peaks := sm.end()
	res.SealPeak, res.SealSpillPeak = peaks[0], peaks[1]
	res.ParquetBytes = fileBytes(out)
	res.ParquetPerB = float64(res.ParquetBytes) / float64(res.EventBytes)
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	quoted := "'" + strings.ReplaceAll(out, "'", "''") + "'"
	if err := db.QueryRowContext(ctx, `SELECT max(row_group_id) + 1 FROM parquet_metadata(`+quoted+`)`).Scan(&res.RowGroups); err != nil {
		t.Fatal(err)
	}
	rs, err := db.QueryContext(ctx, `SELECT path_in_schema, sum(total_compressed_size)::BIGINT, sum(total_uncompressed_size)::BIGINT FROM parquet_metadata(`+quoted+`) GROUP BY 1 ORDER BY min(column_id)`)
	if err != nil {
		t.Fatal(err)
	}
	for rs.Next() {
		var c col
		if err := rs.Scan(&c.Name, &c.Compressed, &c.Uncompressed); err != nil {
			t.Fatal(err)
		}
		res.Columns = append(res.Columns, c)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	_ = rs.Close()
	res.MaxRSSMiB = maxRSSMiB()

	line, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("result: %s", line)
	if *flagOut != "" {
		f, err := os.OpenFile(*flagOut, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.Write(append(line, '\n')); err != nil {
			t.Fatal(err)
		}
	}
}

// TestMeasure143Blob times writing lines to the bodies file alone, the
// work the preview layout adds to ingest: -m143-rows lines of
// -m143-size bytes, as one zstd stream at level 1 and uncompressed.
func TestMeasure143Blob(t *testing.T) {
	if *flagDir == "" {
		t.Skip("set -m143-dir to run")
	}
	gen := newGenerator(*flagSize)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	lines := make([]string, *flagRows)
	for i := range lines {
		lines[i] = string(gen.line(start, int64(i)+1))
	}
	path := filepath.Join(*flagDir, "m143-bodies.zst")
	defer os.Remove(path)
	bl, err := newBlob(path)
	if err != nil {
		t.Fatal(err)
	}
	c0 := cpuNow()
	for _, l := range lines {
		if _, err := bl.add(l); err != nil {
			t.Fatal(err)
		}
	}
	if err := bl.close(); err != nil {
		t.Fatal(err)
	}
	zstdCPU := cpuNow() - c0
	plain := filepath.Join(*flagDir, "m143-bodies.plain")
	defer os.Remove(plain)
	f, err := os.Create(plain)
	if err != nil {
		t.Fatal(err)
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	c0 = cpuNow()
	for _, l := range lines {
		if _, err := bw.WriteString(l); err != nil {
			t.Fatal(err)
		}
	}
	if err := bw.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	plainCPU := cpuNow() - c0
	_ = f.Close()
	n := float64(len(lines))
	t.Logf("blob: %d lines of %d bytes: zstd-1 %.4fms CPU a line, %.3f of the bytes; uncompressed %.4fms CPU a line",
		len(lines), *flagSize, 1000*zstdCPU.Seconds()/n, float64(fileBytes(path))/float64(bl.raw), 1000*plainCPU.Seconds()/n)
}
