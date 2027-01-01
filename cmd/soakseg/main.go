// Command soakseg writes an active segment file full of loadgen-shaped
// events, so seal experiments can start from a full hour of large events
// without ingesting it first (#138). At 32KB events and 1,000 events a
// second an hour is 3.6 million rows, which takes an hour to send
// through Logpond and a few minutes to write here.
//
// Every line is built the way cmd/loadgen builds it and goes through the
// same Extractor and DuckDB appender as the ingest path, into a file
// opened with duckdb.OpenWith at the row group size Logpond derives for
// lines of this size (#192), so the rows, row groups and file format
// match what Logpond writes with expected_load.event_size set to the
// line size:
//
//	soakseg -out /mnt/prebuilt -message-bytes 32768 -rate 1000 -span 1h
//
// It writes <out>/<segment id>.duckdb and prints its path. Copy it into a
// stopped instance's segments/active/ under the id of a window at least
// two hours back, and the first seal pass after startup seals it; see
// "Large events" in docs/soak-test.md.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/fillerwords"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// batchRows is how many rows go to the appender per flush, about the
// events a second of ingest flushes at 1,000 events a second.
const batchRows = 1000

// randomPoolBytes is the size of the text that random filler is cut
// from. Each row takes its filler from a random offset, so rows differ
// and only repeat each other where offsets happen to overlap.
const randomPoolBytes = 64 << 20

type options struct {
	Out          string
	Start        time.Time
	Window       time.Duration
	Span         time.Duration
	Rate         float64
	MessageBytes int
	Filler       string
	Services     int
	Source       string
	Seed         uint64
	MemoryLimit  string
	// RowGroupRows is the file's row group size; 0 derives it from the
	// whole line's size, as Logpond does from expected_load.event_size.
	RowGroupRows int
	Method       string
	Threads      int
	// Attrs "m173" adds the read harness's fields (#322): attributes k
	// (row % 8) and request_id ("r-<row>"), and " needle173 " in 1% of
	// messages, as measure173's own fixtures have. -method sql only.
	Attrs  string
	Logger *slog.Logger
}

// fillSQL writes the rows with INSERT ... SELECT over range(), which
// DuckDB runs on several threads.
func fillSQL(ctx context.Context, conn *duckdb.Connection, opts options, ws time.Time, span time.Duration) (int64, error) {
	c := conn.Conn()
	exec := func(q string, args ...any) error {
		_, err := c.ExecContext(ctx, q, args...)
		return err
	}
	if opts.Threads > 0 {
		if err := exec(fmt.Sprintf("SET threads=%d", opts.Threads)); err != nil {
			return 0, err
		}
	}
	if err := exec("SET preserve_insertion_order=false"); err != nil {
		return 0, err
	}
	gen := newGenerator(opts.Seed, opts.MessageBytes, opts.Services, opts.Filler)
	if err := exec("CREATE TEMP TABLE fillers (k BIGINT, f VARCHAR)"); err != nil {
		return 0, err
	}
	nFill := 1
	if gen.pool != nil || gen.words != nil {
		nFill = 4096
	}
	for k := 0; k < nFill; k++ {
		f := gen.nextFiller()
		if err := exec("INSERT INTO temp.fillers VALUES (?, ?)", k, string(f)); err != nil {
			return 0, err
		}
	}
	total := int64(span.Seconds() * opts.Rate)
	stepUS := int64(1e6 / opts.Rate)
	// extra is the m173 attributes, in both the attributes and the
	// line; needle puts needle173 in 1% of messages. A row is stored as
	// ingest stores it (#143): the message once, and the rest of the
	// line with the offset the message goes back at. The messages hold
	// no byte a JSON string escapes, so each is its own canonical
	// encoding between the quotes.
	extra, needle := `''`, `''`
	if opts.Attrs == "m173" {
		extra = `',"k":' || (r.i % 8) || ',"request_id":"r-' || r.i || '"'`
		needle = `CASE WHEN hash(r.i, 6) % 100 = 0 THEN 'needle173 ' ELSE '' END`
	}
	q := `INSERT INTO ` + duckdb.CatalogA + `.events ("timestamp", service, level, message, host, source, attributes, rest, message_at, line_bytes)
SELECT ts, svc, lvl, msg, 'soakseg', ?, '{"duration_ms":' || dur || ',"user_id":' || uid || extra || '}',
  head || tail, strlen(head), strlen(head) + strlen(msg) + 2 + strlen(tail)
FROM (SELECT *,
  '{"timestamp":"' || strftime(ts, '%Y-%m-%dT%H:%M:%S.%fZ') || '","service":"' || svc || '","level":"' || lvl ||
  '","host":"soakseg","message":' AS head,
  ',"user_id":' || uid || ',"duration_ms":' || dur || extra || '}' AS tail
FROM (
  SELECT r.i, ?::TIMESTAMP + to_microseconds(r.i * ?) AS ts,
    'svc-' || lpad((hash(r.i, 1) % ?)::VARCHAR, 2, '0') AS svc,
    ['info','info','info','warn','error','debug'][1 + (hash(r.i, 2) % 6)::INTEGER] AS lvl,
    'loadgen seq=' || (r.i + 1) || ' ' || ` + needle + ` || 'filler=' || f.f AS msg,
    ` + extra + ` AS extra,
    hash(r.i, 3) % 10000 AS uid, hash(r.i, 4) % 5000 AS dur
  FROM range(?, ?) r(i) JOIN temp.fillers f ON f.k = hash(r.i, 5) % ?
))`
	chunk := int64(rowGroupRows(opts))
	began := time.Now()
	var written int64
	for written < total {
		end := min(written+chunk, total)
		if err := exec(q, opts.Source, ws.UTC(), stepUS, opts.Services, written, end, nFill); err != nil {
			return written, err
		}
		written = end
		el := time.Since(began).Seconds()
		opts.Logger.Info("progress", "rows", written, "of", total, "rows_per_sec", int(float64(written)/el))
	}
	if err := exec("CHECKPOINT"); err != nil {
		return written, err
	}
	return written, nil
}

func main() {
	var opts options
	var start string
	flag.StringVar(&opts.Out, "out", ".", "directory to write the segment file into")
	flag.StringVar(&start, "start", "", "window start, RFC 3339 (default: the window that began 3 windows ago)")
	flag.DurationVar(&opts.Window, "window", time.Hour, "segment window, as configured in segment_window")
	flag.DurationVar(&opts.Span, "span", 0, "how much of the window to fill from its start (default: all of it)")
	flag.Float64Var(&opts.Rate, "rate", 1000, "events per second of window time")
	flag.IntVar(&opts.MessageBytes, "message-bytes", 32768, "filler bytes in each message, as loadgen's -message-bytes")
	flag.StringVar(&opts.Filler, "filler", "repeat", "repeat: the same filler in every message, as loadgen -fixed-filler sends; random: different random letters in every message; words: random words from loadgen's vocabulary, as loadgen sends by default")
	flag.IntVar(&opts.Services, "services", 8, "distinct service names")
	flag.StringVar(&opts.Source, "source", "default", "source name stored on every row")
	flag.Uint64Var(&opts.Seed, "seed", 42, "RNG seed")
	flag.StringVar(&opts.MemoryLimit, "memory-limit", "1GB", "DuckDB memory_limit while writing")
	flag.IntVar(&opts.RowGroupRows, "row-group-rows", 0, "rows per row group (0: what Logpond derives for lines of this size)")
	flag.StringVar(&opts.Method, "method", "sql", "sql: INSERT ... SELECT, a few times faster; appender: every line through the ingest Extractor and appender")
	flag.IntVar(&opts.Threads, "threads", 0, "DuckDB threads for -method sql (0: all cores)")
	flag.StringVar(&opts.Attrs, "attrs", "", "m173: add the sealed-read harness's attributes k and request_id and needle173 in 1% of messages (-method sql only)")
	flag.Parse()

	opts.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	if start != "" {
		t, err := time.Parse(time.RFC3339, start)
		if err != nil {
			fmt.Fprintf(os.Stderr, "soakseg: -start: %v\n", err)
			os.Exit(2)
		}
		opts.Start = t
	} else {
		opts.Start = time.Now().Add(-3 * opts.Window)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	path, rows, err := run(ctx, opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "soakseg: %v\n", err)
		os.Exit(1)
	}
	opts.Logger.Info("segment written", "path", path, "rows", rows)
	fmt.Println(path)
}

// run writes the segment and returns its path and row count.
func run(ctx context.Context, opts options) (string, int64, error) {
	if opts.Window <= 0 {
		return "", 0, errors.New("window must be > 0")
	}
	if opts.Rate <= 0 {
		return "", 0, errors.New("rate must be > 0")
	}
	if opts.Services <= 0 {
		return "", 0, errors.New("services must be > 0")
	}
	span := opts.Span
	if span <= 0 || span > opts.Window {
		span = opts.Window
	}
	switch opts.Filler {
	case "repeat", "random", "words":
	default:
		return "", 0, fmt.Errorf("filler must be repeat, random or words, not %q", opts.Filler)
	}
	switch opts.Method {
	case "sql", "appender":
	default:
		return "", 0, fmt.Errorf("method must be sql or appender, not %q", opts.Method)
	}
	switch {
	case opts.Attrs != "" && opts.Attrs != "m173":
		return "", 0, fmt.Errorf("attrs must be m173 or empty, not %q", opts.Attrs)
	case opts.Attrs != "" && opts.Method != "sql":
		return "", 0, errors.New("-attrs m173 needs -method sql")
	}

	ws := segments.WindowStart(opts.Start, opts.Window)
	id := segments.SegmentID(ws, opts.Window)
	if err := os.MkdirAll(opts.Out, 0o755); err != nil {
		return "", 0, err
	}
	path := filepath.Join(opts.Out, id+".duckdb")
	if _, err := os.Stat(path); err == nil {
		return "", 0, fmt.Errorf("%s already exists", path)
	}

	rows := rowGroupRows(opts)
	opts.Logger.Info("writing segment", "path", path, "row_group_rows", rows)
	// A checkpoint threshold no WAL reaches keeps every row in the
	// segment's first file, so the one file holds the segment (#204).
	conn, err := duckdb.OpenWith(ctx, path, duckdb.OpenOptions{MemoryLimit: opts.MemoryLimit, RowGroupSize: rows, CheckpointBytes: 1 << 50})
	if err != nil {
		return "", 0, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = conn.Close()
		}
	}()

	if opts.Method == "sql" {
		n, err := fillSQL(ctx, conn, opts, ws, span)
		if err != nil {
			return "", n, err
		}
		closed = true
		if err := conn.Close(); err != nil {
			return "", n, err
		}
		return path, n, nil
	}

	src := config.Defaults().Sources[0]
	ex := ingest.NewExtractor(ingest.SourceFromConfig(opts.Source, src.Extract))
	gen := newGenerator(opts.Seed, opts.MessageBytes, opts.Services, opts.Filler)

	total := int64(span.Seconds() * opts.Rate)
	step := time.Duration(float64(time.Second) / opts.Rate)
	events := make([]ingest.Event, 0, batchRows)
	began := time.Now()
	lastLog := began
	var written int64
	for written < total {
		if err := ctx.Err(); err != nil {
			return "", written, err
		}
		events = events[:0]
		for i := 0; i < batchRows && written+int64(len(events)) < total; i++ {
			n := written + int64(len(events))
			ev, err := ex.Extract(gen.line(ws.Add(time.Duration(n)*step), n+1))
			if err != nil {
				return "", written, fmt.Errorf("extracting generated line: %w", err)
			}
			events = append(events, ev)
		}
		if err := conn.InsertBatch(ctx, events); err != nil {
			return "", written, err
		}
		written += int64(len(events))
		if time.Since(lastLog) >= 30*time.Second {
			lastLog = time.Now()
			el := time.Since(began).Seconds()
			opts.Logger.Info("progress", "rows", written, "of", total, "rows_per_sec", int(float64(written)/el))
		}
	}
	// Checkpoint so the file holds every row and no WAL is left to replay.
	if err := conn.CheckpointAll(ctx); err != nil {
		return "", written, fmt.Errorf("checkpointing: %w", err)
	}
	closed = true
	if err := conn.Close(); err != nil {
		return "", written, err
	}
	return path, written, nil
}

// generator builds lines in cmd/loadgen's shape: a timestamp, service,
// level, host, a message of "loadgen seq=<n> filler=<filler>", and two
// numeric attributes.
type generator struct {
	rng      *rand.Rand
	services []string
	levels   []string
	filler   []byte
	pool     []byte
	// words is loadgen's vocabulary, for -filler words (#141).
	words [][]byte
	size  int
	buf   []byte
	wbuf  bytes.Buffer
}

// rowGroupRows is opts.RowGroupRows, or the row group Logpond derives
// for events the size of a whole generated line (PRD §8.6.3): the
// filler plus the JSON and message around it.
func rowGroupRows(opts options) int {
	if opts.RowGroupRows > 0 {
		return opts.RowGroupRows
	}
	gen := newGenerator(opts.Seed, opts.MessageBytes, opts.Services, opts.Filler)
	return limits.RowGroupRows(int64(len(gen.line(time.Unix(0, 0).UTC(), 1))))
}

func newGenerator(seed uint64, msgBytes, nServices int, mode string) *generator {
	r := rand.New(rand.NewPCG(seed, seed^0x9E3779B97F4A7C15))
	if nServices < 1 {
		nServices = 1
	}
	if msgBytes < 32 {
		msgBytes = 32
	}
	g := &generator{
		rng:    r,
		levels: []string{"info", "info", "info", "warn", "error", "debug"},
		size:   msgBytes,
	}
	for i := 0; i < nServices; i++ {
		g.services = append(g.services, fmt.Sprintf("svc-%02d", i))
	}
	text := func(n int) []byte {
		const alphabet = "abcdefghijklmnopqrstuvwxyz "
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[r.IntN(len(alphabet))]
		}
		return b
	}
	switch mode {
	case "random":
		g.pool = text(max(randomPoolBytes, 2*msgBytes))
	case "words":
		g.words = fillerwords.Vocabulary(r)
	default:
		g.filler = text(msgBytes)
	}
	return g
}

// nextFiller is the next message's filler: the repeated one, a cut of
// the random pool, or fresh random words. It is valid until the next
// call.
func (g *generator) nextFiller() []byte {
	switch {
	case g.pool != nil:
		off := g.rng.IntN(len(g.pool) - g.size)
		return g.pool[off : off+g.size]
	case g.words != nil:
		g.wbuf.Reset()
		fillerwords.Write(&g.wbuf, g.words, g.rng, g.size)
		return g.wbuf.Bytes()
	}
	return g.filler
}

func (g *generator) line(ts time.Time, seq int64) []byte {
	b := g.buf[:0]
	b = append(b, `{"timestamp":"`...)
	b = ts.UTC().AppendFormat(b, time.RFC3339Nano)
	b = append(b, `","service":"`...)
	b = append(b, g.services[g.rng.IntN(len(g.services))]...)
	b = append(b, `","level":"`...)
	b = append(b, g.levels[g.rng.IntN(len(g.levels))]...)
	b = append(b, `","host":"soakseg","message":"loadgen seq=`...)
	b = strconv.AppendInt(b, seq, 10)
	b = append(b, ` filler=`...)
	b = append(b, g.nextFiller()...)
	b = append(b, `","user_id":`...)
	b = strconv.AppendUint(b, uint64(g.rng.Uint32N(10_000)), 10)
	b = append(b, `,"duration_ms":`...)
	b = strconv.AppendUint(b, uint64(g.rng.Uint32N(5_000)), 10)
	b = append(b, "}"...)
	g.buf = b
	return b
}
