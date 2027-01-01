// Package reader reads sealed and archived Parquet segments without the
// Logpond service: no catalog, no config file, no running server. It
// powers the `logpond read` command.
//
// Queries use the server's own search parser and SQL compiler, so a
// query copied from the search bar matches the same rows. Each file's
// WHERE clause is compiled for the promoted columns that file stores,
// and old (plain TIMESTAMP, VARCHAR attributes) and new (TIMESTAMPTZ,
// JSON attributes) segments are read side by side.
//
// The DuckDB Go driver materializes a query's whole result before the
// first row comes back, so one ORDER BY over every file cannot stream.
// The reader instead walks the time line in windows sized from each
// file's row-group timestamp statistics, runs one bounded query per
// window, and halves a window that holds more rows than one batch.
// DuckDB prunes row groups outside the window, memory stays bounded by
// the batch, and rows come out in timestamp order across all files.
package reader

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Defaults for Options.
const (
	DefaultMemoryLimit = "64MB"
	DefaultBatchSize   = 5000
	DefaultThreads     = 2
)

// requiredColumns are the PRD §7.2 row schema columns every segment
// has, whatever its schema version. lineColumns are the columns that
// hold the event's line, by schema version (#143).
var requiredColumns = []string{"timestamp", "service", "level", "message", "host", "source", "attributes"}

var lineColumns = map[int][]string{
	query.SchemaV1: {"raw"},
	query.SchemaV2: {"rest", "message_at", "line_bytes"},
}

// Options configures a Reader.
type Options struct {
	// Paths are files, directories (walked for *.parquet), manifests
	// or glob patterns.
	Paths []string
	// Query is a search bar query; empty matches every event.
	Query string
	// From and To bound event time, inclusive, like the server's time
	// range. A zero value leaves that side open.
	From, To time.Time
	// Desc returns newest events first, as the search view does.
	Desc bool
	// MemoryLimit is DuckDB's memory_limit, for example "64MB". Empty
	// derives it from the files (#173): the larger of DefaultMemoryLimit
	// and Threads times the most one thread needs to read one of them.
	// A set limit too small for one thread fails Open, naming the file
	// and the limit it needs.
	MemoryLimit string
	// BatchSize caps the rows one window query returns.
	BatchSize int
	// Threads is DuckDB's thread count.
	Threads int
}

// QueryError reports a query that does not parse or compile.
type QueryError struct {
	Col int
	Msg string
}

func (e *QueryError) Error() string {
	if e.Col > 0 {
		return fmt.Sprintf("invalid query at column %d: %s", e.Col, e.Msg)
	}
	return "invalid query: " + e.Msg
}

// IsQueryError reports whether err is a *QueryError.
func IsQueryError(err error) bool {
	var qe *QueryError
	return errors.As(err, &qe)
}

// interval is one row group's (or one file's) time span in UTC
// microseconds, inclusive at both ends.
type interval struct {
	min, max int64
	rows     int64
}

// file is one input file after inspection.
type file struct {
	segmentFile
	// schemaKey is the file's column names joined with NUL, which no
	// column name holds (a promoted name may hold a comma, #224).
	schemaKey string
	// footerBytes is the file's footer on disk (#304); 0 if unknown.
	footerBytes int64
	layout      query.Layout
	intervals   []interval
	min, max    int64
	// types is every column's DuckDB type. stats is the file's column
	// statistics (#305), read only for a query whose WHERE could rule
	// a file out, and nil when they could not be read; ruledOut is set
	// when the WHERE rules the file out, so it is never read.
	types    map[string]string
	columns  []query.FileColumn
	stats    *query.FileStats
	ruledOut bool
}

// group is the files sharing one schema, read with one read_parquet
// call and one compiled WHERE clause.
type group struct {
	files  []*file
	where  query.Compiled
	layout query.Layout
}

// Reader reads events from a set of segment files.
type Reader struct {
	opts    Options
	conn    *duckdb.Connection
	tmpDir  string
	files   []*file
	groups  []*group
	from    int64 // inclusive, UTC microseconds
	toEx    int64 // exclusive
	hasData bool
}

// Open resolves the paths, parses the query and inspects every file.
func Open(ctx context.Context, opts Options) (*Reader, error) {
	if len(opts.Paths) == 0 {
		return nil, &InputError{Path: ".", Msg: "no files given"}
	}
	explicitLimit := opts.MemoryLimit != ""
	if !explicitLimit {
		opts.MemoryLimit = DefaultMemoryLimit
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = DefaultBatchSize
	}
	if opts.Threads <= 0 {
		opts.Threads = DefaultThreads
	}
	if !opts.From.IsZero() && !opts.To.IsZero() && opts.To.Before(opts.From) {
		return nil, fmt.Errorf("--to %s is before --from %s", opts.To.UTC().Format(time.RFC3339), opts.From.UTC().Format(time.RFC3339))
	}

	pres, err := parser.Parse(opts.Query)
	if err != nil {
		var pe parser.ParseError
		if errors.As(err, &pe) {
			return nil, &QueryError{Col: pe.Col, Msg: pe.Msg}
		}
		return nil, &QueryError{Msg: err.Error()}
	}
	if pres.Filter != nil {
		if err := query.Validate(pres.Filter); err != nil {
			return nil, &QueryError{Msg: err.Error()}
		}
		if err := query.CheckFilterTypes(pres.Filter); err != nil {
			return nil, &QueryError{Msg: err.Error()}
		}
	}

	segs, err := resolve(opts.Paths)
	if err != nil {
		return nil, err
	}

	r := &Reader{opts: opts, from: minMicros, toEx: maxMicros}
	if !opts.From.IsZero() {
		r.from = opts.From.UTC().UnixMicro()
	}
	if !opts.To.IsZero() {
		r.toEx = opts.To.UTC().UnixMicro() + 1
	}

	if err := r.openDB(ctx); err != nil {
		return nil, err
	}
	for _, s := range segs {
		if s.Manifest != nil && !r.overlaps(s.Manifest.TimeStart.UnixMicro(), s.Manifest.TimeEnd.UnixMicro()) {
			continue // the manifest's bounds are the file's min and max event time
		}
		if s.Duck, err = r.duckPath(ctx, s.Path); err != nil {
			_ = r.Close()
			return nil, err
		}
		fb, err := r.fitFooter(ctx, s.Path, explicitLimit)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		f, err := r.inspect(ctx, s)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		f.footerBytes = fb
		if len(f.intervals) > 0 && r.overlaps(f.min, f.max) {
			r.files = append(r.files, f)
		}
	}
	if err := r.sizeMemory(ctx, explicitLimit); err != nil {
		_ = r.Close()
		return nil, err
	}
	if err := r.compile(ctx, pres); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

// MemoryError reports a set memory limit too small to read a file on
// one thread (#173).
type MemoryError struct {
	Path  string
	Need  int64
	Limit string
}

func (e *MemoryError) Error() string {
	return fmt.Sprintf("%s: reading it needs a memory limit of at least %s; --memory-limit is %s", e.Path, formatKB(e.Need), e.Limit)
}

// mostNeed is a need no file has, 64TiB. A footer can claim chunks of up to
// 2^63 bytes (#411), which would lift the memory limit, or overflow it.
const mostNeed = 1 << 46

// sizeMemory sizes the memory limit from the files' footers (#173): a
// derived limit grows to Threads times the largest one-thread need, a
// set one too small for one thread is an error. The need includes the
// file's footer, read under memory_limit (#304): each thread holds one
// while it opens a file. Their parsed copies live outside memory_limit.
func (r *Reader) sizeMemory(ctx context.Context, explicit bool) error {
	var need int64
	var path string
	for _, f := range r.files {
		n, _, err := query.SealedNeed(ctx, r.conn.DB(), f.Duck)
		if err != nil {
			return &InputError{Path: f.Path, Msg: duckReason(err)}
		}
		if n > mostNeed {
			return &InputError{Path: f.Path, Msg: "its footer gives column sizes that cannot be right"}
		}
		n += f.footerBytes
		if n > need {
			need, path = n, f.Path
		}
	}
	if explicit {
		limit, err := config.ParseDuckDBSize(r.opts.MemoryLimit)
		if err == nil && limit > 0 && limit < need {
			return &MemoryError{Path: path, Need: need, Limit: r.opts.MemoryLimit}
		}
		return nil
	}
	// The default, or what fitFooter raised it to.
	floor, _ := config.ParseDuckDBSize(r.opts.MemoryLimit)
	want := int64(r.opts.Threads) * need
	if want <= floor {
		return nil
	}
	r.opts.MemoryLimit = formatKB(want)
	if err := r.applyLimit(ctx); err != nil {
		return fmt.Errorf("setting the memory limit: %w", err)
	}
	return nil
}

// applyLimit sets the memory limit in opts, and the thread count again:
// SetMemoryLimit goes back to a thread per CPU on a connection without an
// expected event size. DuckDB opens as many files ahead as it has threads
// and holds each one's footer while it reads it, so a limit for Threads of
// them ran out of memory on files with large footers (#394).
func (r *Reader) applyLimit(ctx context.Context) error {
	if err := r.conn.SetMemoryLimit(ctx, r.opts.MemoryLimit); err != nil {
		return err
	}
	return r.applyThreads(ctx)
}

func (r *Reader) applyThreads(ctx context.Context) error {
	if _, err := r.conn.Conn().ExecContext(ctx, fmt.Sprintf("SET GLOBAL threads=%d", r.opts.Threads)); err != nil {
		return fmt.Errorf("setting the thread count: %w", err)
	}
	return nil
}

// formatKB is n bytes as a DuckDB size in KB, rounded up.
func formatKB(n int64) string { return fmt.Sprintf("%dKB", (n+999)/1000) }

const (
	minMicros = int64(-1) << 62
	maxMicros = int64(1) << 62
)

func (r *Reader) overlaps(lo, hi int64) bool { return lo < r.toEx && hi >= r.from }

func (r *Reader) openDB(ctx context.Context) error {
	tmp, err := os.MkdirTemp("", "logpond-read-")
	if err != nil {
		return fmt.Errorf("creating temp dir: %w", err)
	}
	r.tmpDir = tmp
	conn, err := duckdb.Open(ctx, "", r.opts.MemoryLimit)
	if err != nil {
		_ = os.RemoveAll(tmp)
		return fmt.Errorf("opening duckdb: %w", err)
	}
	r.conn = conn
	if err := r.applyThreads(ctx); err != nil {
		_ = r.Close()
		return err
	}
	// Every statement runs on the connection duckdb.Open keeps open:
	// the reader runs one query at a time.
	for _, stmt := range []string{
		"SET GLOBAL temp_directory='" + escape(tmp) + "'",
		"SET enable_progress_bar=false",
		"SET GLOBAL parquet_metadata_cache=true",
		// Planning without these passes no longer grows with the square
		// of a file's row groups (#305).
		"SET GLOBAL disabled_optimizers='" + query.SealedDisabledOptimizers + "'",
	} {
		if _, err := conn.Conn().ExecContext(ctx, stmt); err != nil {
			_ = r.Close()
			return fmt.Errorf("configuring duckdb (%s): %w", stmt, err)
		}
	}
	return nil
}

// Close releases DuckDB and its temp directory.
func (r *Reader) Close() error {
	var err error
	if r.conn != nil {
		err = r.conn.Close()
		r.conn = nil
	}
	if r.tmpDir != "" {
		_ = os.RemoveAll(r.tmpDir)
		r.tmpDir = ""
	}
	return err
}

// Files reports how many files the reader will query after time
// pruning.
func (r *Reader) Files() int { return len(r.files) }

// footerHeadroom is what a footer's read needs past the footer itself:
// 4MiB measured, 16MiB given (#304).
const footerHeadroom int64 = 16 << 20

// fitFooter raises a derived memory limit to fit the file's footer,
// which DuckDB reads into one buffer under memory_limit (#304): a
// footer over the 64MB default less the headroom could not be read at
// all. A limit the user set is left alone, and so is a file without a
// readable footer length, which inspect then reports.
func (r *Reader) fitFooter(ctx context.Context, path string, explicit bool) (int64, error) {
	fb, err := duckdb.ParquetFooterBytes(path)
	if err != nil {
		return 0, nil
	}
	if explicit {
		return fb, nil
	}
	cur, _ := config.ParseDuckDBSize(r.opts.MemoryLimit)
	if want := fb + footerHeadroom; want > cur {
		r.opts.MemoryLimit = formatKB(want)
		if err := r.applyLimit(ctx); err != nil {
			return 0, fmt.Errorf("setting the memory limit: %w", err)
		}
	}
	return fb, nil
}

// inspect reads a file's schema and its row-group time statistics.
func (r *Reader) inspect(ctx context.Context, s segmentFile) (*file, error) {
	db := r.conn.Conn()
	rows, err := db.QueryContext(ctx, "DESCRIBE SELECT * FROM "+readParquet([]string{s.Duck}, "", ""))
	if err != nil {
		return nil, &InputError{Path: s.Path, Msg: "reading Parquet schema: " + duckReason(err)}
	}
	cols := map[string]string{}
	var schema []string
	var columns []query.FileColumn
	for rows.Next() {
		var name, typ string
		var a, b, c, d sql.NullString
		if err := rows.Scan(&name, &typ, &a, &b, &c, &d); err != nil {
			rows.Close()
			return nil, fmt.Errorf("%s: scanning schema: %w", s.Path, err)
		}
		cols[name] = typ
		schema = append(schema, name+" "+typ)
		columns = append(columns, query.FileColumn{Name: name, Type: typ})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, &InputError{Path: s.Path, Msg: "reading Parquet schema: " + duckReason(err)}
	}
	layout := query.LayoutOf(cols)
	var missing []string
	for _, c := range append(append([]string{}, requiredColumns...), lineColumns[layout.SchemaVersion()]...) {
		if _, ok := cols[c]; !ok {
			missing = append(missing, c)
		}
	}
	if len(missing) > 0 {
		return nil, &InputError{Path: s.Path, Msg: "not a Logpond segment (missing columns: " + strings.Join(missing, ", ") + ")"}
	}
	for c := range cols {
		if query.ReservedColumn(c) {
			return nil, &InputError{Path: s.Path, Msg: fmt.Sprintf("column %q has a name that Logpond uses itself", c)}
		}
	}
	// A file in nanoseconds with a zone is TIMESTAMPTZ_NS since DuckDB 2.0;
	// before, it was a TIMESTAMP WITH TIME ZONE as well (#453).
	if t := cols["timestamp"]; t != "TIMESTAMP" && t != "TIMESTAMP WITH TIME ZONE" && t != "TIMESTAMPTZ_NS" {
		return nil, &InputError{Path: s.Path, Msg: "not a Logpond segment (timestamp column is " + t + ")"}
	}
	f := &file{segmentFile: s, schemaKey: strings.Join(schema, "\x00"), layout: layout, types: cols, columns: columns}

	stats, err := db.QueryContext(ctx, `SELECT row_group_num_rows,
		epoch_us(TRY_CAST(stats_min_value AS TIMESTAMPTZ)), epoch_us(TRY_CAST(stats_max_value AS TIMESTAMPTZ))
		FROM parquet_metadata('`+escape(s.Duck)+`') WHERE path_in_schema = 'timestamp'`)
	if err != nil {
		return nil, &InputError{Path: s.Path, Msg: "reading Parquet metadata: " + duckReason(err)}
	}
	complete := true
	for stats.Next() {
		var n int64
		var lo, hi sql.NullInt64
		if err := stats.Scan(&n, &lo, &hi); err != nil {
			stats.Close()
			return nil, fmt.Errorf("%s: scanning metadata: %w", s.Path, err)
		}
		if n == 0 {
			continue
		}
		if !lo.Valid || !hi.Valid {
			complete = false
			continue
		}
		f.intervals = append(f.intervals, interval{min: lo.Int64, max: hi.Int64, rows: n})
	}
	stats.Close()
	if !complete {
		// No usable statistics: one interval for the whole file.
		var n int64
		var lo, hi sql.NullInt64
		q := `SELECT count(*), epoch_us(min(CAST("timestamp" AS TIMESTAMPTZ))), epoch_us(max(CAST("timestamp" AS TIMESTAMPTZ))) FROM ` + readParquet([]string{s.Duck}, "", cols["timestamp"])
		if err := db.QueryRowContext(ctx, q).Scan(&n, &lo, &hi); err != nil {
			return nil, fmt.Errorf("%s: reading time range: %w", s.Path, duckError{err})
		}
		f.intervals = nil
		if n > 0 && lo.Valid && hi.Valid {
			f.intervals = []interval{{min: lo.Int64, max: hi.Int64, rows: n}}
		}
	}
	for i, iv := range f.intervals {
		if i == 0 || iv.min < f.min {
			f.min = iv.min
		}
		if i == 0 || iv.max > f.max {
			f.max = iv.max
		}
	}
	return f, nil
}

// promotedFromFiles derives the promoted fields from the files' own
// columns, since there is no config to read them from. A field stored
// with different types in different files takes the type of the file
// with the newest events, the closest thing to the current config.
func promotedFromFiles(files []*file) promote.Snapshot {
	type pick struct {
		typ promote.Type
		at  int64
	}
	picks := map[string]pick{}
	for _, f := range files {
		f.layout.Promoted(func(name, sqlType string) {
			var t promote.Type
			switch sqlType {
			case "VARCHAR":
				t = promote.TypeString
			case "DOUBLE":
				t = promote.TypeNumber
			case "BOOLEAN":
				t = promote.TypeBool
			default:
				return
			}
			if p, ok := picks[name]; !ok || f.max > p.at {
				picks[name] = pick{typ: t, at: f.max}
			}
		})
	}
	fields := make([]promote.Field, 0, len(picks))
	for name, p := range picks {
		fields = append(fields, promote.Field{Name: name, Type: p.typ})
	}
	sort.Slice(fields, func(i, j int) bool { return fields[i].Name < fields[j].Name })
	return promote.NewSnapshot(fields)
}

// compile groups the files by schema and compiles the query's WHERE
// clause once per group, for the promoted columns that group stores.
func (r *Reader) compile(ctx context.Context, pres parser.Result) error {
	if err := query.CheckTimestampFilter(ctx, r.conn.Conn(), pres.Filter); errors.Is(err, query.ErrTimestampCheck) {
		return err
	} else if err != nil {
		return &QueryError{Msg: err.Error()}
	}
	promoted := promotedFromFiles(r.files)
	byKey := map[string]*group{}
	for _, f := range r.files {
		g, ok := byKey[f.schemaKey]
		if !ok {
			var filterC query.Compiled
			if pres.Filter != nil {
				c, err := query.CompileWith(pres.Filter, promoted, f.layout)
				if err != nil {
					return &QueryError{Msg: err.Error()}
				}
				filterC = c
			}
			// Free text reads the file's line column, raw or rest, so
			// it compiles per group like the filter (#143).
			g = &group{where: query.CombineAnd(filterC, query.CompileSearchFor(pres.Search, f.layout)), layout: f.layout}
			byKey[f.schemaKey] = g
			r.groups = append(r.groups, g)
		}
		if g.where.CanRuleOut() {
			// Without statistics the file is read, as before #305.
			if fs, err := query.ReadFileStats(ctx, r.conn.Conn(), f.Duck, f.columns); err == nil {
				f.stats = fs
			}
			f.ruledOut = g.where.RuledOut(f.stats)
		}
		g.files = append(g.files, f)
	}
	return nil
}

// Columns selects what a pass reads.
type Columns int

const (
	// AllColumns reads every field of an event.
	AllColumns Columns = iota
	// AttributesOnly reads the timestamp and attributes, for the CSV
	// header pass.
	AttributesOnly
)

// Each hands every matching event to fn in timestamp order (newest
// first when Options.Desc is set) and stops after limit events (no
// limit when limit <= 0). It returns the number of events handed to fn.
func (r *Reader) Each(ctx context.Context, cols Columns, limit int, fn func(query.ResultEvent) error) (int, error) {
	var all []interval
	lo, hi := maxMicros, minMicros
	for _, f := range r.files {
		for _, iv := range f.intervals {
			all = append(all, iv)
			if iv.min < lo {
				lo = iv.min
			}
			if iv.max > hi {
				hi = iv.max
			}
		}
	}
	if len(all) == 0 {
		return 0, nil
	}
	start, end := max(lo, r.from), min(hi+1, r.toEx) // [start, end)
	if start >= end {
		return 0, nil
	}
	est := func(a, b int64) float64 {
		var n float64
		for _, iv := range all {
			s, e := max(a, iv.min), min(b, iv.max+1)
			if e > s {
				n += float64(iv.rows) * float64(e-s) / float64(iv.max+1-iv.min)
			}
		}
		return n
	}

	batch := r.opts.BatchSize
	target := float64(batch)
	sent := 0
	cursor := start
	if r.opts.Desc {
		cursor = end
	}
	for {
		if limit > 0 && sent >= limit {
			return sent, nil
		}
		if (!r.opts.Desc && cursor >= end) || (r.opts.Desc && cursor <= start) {
			return sent, nil
		}
		// Pick the window [a, b) next to the cursor holding about target
		// rows by the statistics.
		var a, b int64
		if r.opts.Desc {
			b = cursor
			a = searchBound(start, b, func(x int64) bool { return est(x, b) <= target })
		} else {
			a = cursor
			b = searchBoundUp(a, end, func(x int64) bool { return est(a, x) >= target })
		}
		want := batch
		limited := false
		if limit > 0 && limit-sent <= batch {
			want, limited = limit-sent, true
		}
		for {
			n := want + 1
			if limited {
				n = want
			}
			if b-a <= 1 {
				n = 0 // one microsecond cannot be split; read all of it
			}
			evs, err := r.window(ctx, cols, a, b, n)
			if err != nil {
				return sent, err
			}
			if !limited && n > 0 && len(evs) > want {
				// Too many rows for one batch: halve the window and retry.
				if r.opts.Desc {
					a = a + (b-a)/2
				} else {
					b = a + (b-a)/2
				}
				target = max(est(a, b), 1)
				continue
			}
			for _, ev := range evs {
				if err := fn(ev); err != nil {
					return sent, err
				}
				sent++
				if limit > 0 && sent >= limit {
					return sent, nil
				}
			}
			// A selective query leaves windows mostly empty: widen the
			// next one toward three quarters of a batch, at most 4x.
			if len(evs) < batch/2 {
				target *= min(4, float64(batch)*0.75/float64(max(len(evs), 1)))
			}
			break
		}
		if r.opts.Desc {
			cursor = a
		} else {
			cursor = b
		}
	}
}

// searchBoundUp returns the smallest x in (lo, hi] with ok(x), or hi.
// ok must be monotone (false then true).
func searchBoundUp(lo, hi int64, ok func(int64) bool) int64 {
	if !ok(hi) {
		return hi
	}
	l, h := lo+1, hi
	for l < h {
		m := l + (h-l)/2
		if ok(m) {
			h = m
		} else {
			l = m + 1
		}
	}
	return l
}

// searchBound returns the smallest x in [lo, hi) with ok(x), where ok
// is monotone (false then true), so the window [x, hi) is as wide as
// possible while ok holds. It returns hi-1 when ok(hi-1) is false.
func searchBound(lo, hi int64, ok func(int64) bool) int64 {
	if ok(lo) {
		return lo
	}
	l, h := lo, hi-1
	if !ok(h) {
		return h
	}
	for h-l > 1 {
		m := l + (h-l)/2
		if ok(m) {
			h = m
		} else {
			l = m
		}
	}
	return h
}

// window reads the events in [a, b) (UTC microseconds) across every
// file that overlaps it, sorted, at most n of them (n <= 0: all).
func (r *Reader) window(ctx context.Context, cols Columns, a, b int64, n int) ([]query.ResultEvent, error) {
	evs, err := r.windowOf(ctx, cols, a, b, n, nil)
	if err == nil || len(r.files) == 1 || !query.IsDataError(err) {
		return evs, err
	}
	// DuckDB often does not say which file: read them one by one (#425).
	for _, f := range r.files {
		if _, ferr := r.windowOf(ctx, cols, a, b, n, f); query.IsDataError(ferr) {
			return nil, &InputError{Path: f.Path, Msg: "cannot be read: " + duckReason(ferr)}
		}
	}
	return nil, err
}

// windowOf is window for one file, or for all with nil.
func (r *Reader) windowOf(ctx context.Context, cols Columns, a, b int64, n int, only *file) ([]query.ResultEvent, error) {
	// Each group selects a stored row's columns for its own schema
	// version, in the same order, so the groups union.
	const ts = `CAST("timestamp" AS TIMESTAMPTZ) AS "timestamp"`
	attrsOnly := cols == AttributesOnly
	from := time.UnixMicro(a).UTC()
	to := time.UnixMicro(b).UTC()
	var parts []string
	var args []any
	for _, g := range r.groups {
		var paths []string
		for _, f := range g.files {
			if (only == nil || f == only) && f.min < b && f.max >= a && !f.ruledOut {
				paths = append(paths, f.Duck)
			}
		}
		if len(paths) == 0 {
			continue
		}
		where := query.CombineAnd(query.Compiled{SQL: `"timestamp" >= ? AND "timestamp" < ?`, Args: []any{from, to}}, g.where)
		fileCol, row, tie, rowOpt := g.positions()
		src := g.layout.Masked(readParquet(paths, ", filename='"+fileCol+"'"+rowOpt, g.files[0].types["timestamp"]), where)
		args = append(args, where.Args...)
		parts = append(parts, "SELECT "+query.StoredRowSelect(g.layout, attrsOnly, ts)+
			", "+fileCol+" AS lp_file, "+row+" AS lp_row, "+tie+" AS lp_tie FROM "+src+" WHERE "+where.SQL)
	}
	if len(parts) == 0 {
		return nil, nil
	}
	dir := "ASC"
	if r.opts.Desc {
		dir = "DESC"
	}
	sqlText := "SELECT * FROM (" + strings.Join(parts, " UNION ALL ") + `) ORDER BY "timestamp" ` + dir + ", lp_file " + dir + ", lp_row " + dir + ", lp_tie " + dir
	if n > 0 {
		sqlText += fmt.Sprintf(" LIMIT %d", n)
	}
	rows, err := r.conn.Conn().QueryContext(ctx, sqlText, args...)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", describeFiles(r.segmentFiles()), duckError{err})
	}
	defer rows.Close()
	var out []query.ResultEvent
	for rows.Next() {
		var file string
		var row, tie int64
		ev, err := query.ScanStoredRow(rows, attrsOnly, &file, &row, &tie)
		if err != nil {
			return nil, fmt.Errorf("scanning row: %w", err)
		}
		ev.SegmentID = file
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading %s: %w", describeFiles(r.segmentFiles()), duckError{err})
	}
	return out, nil
}

// readParquet is a read_parquet call over paths (from duckPath), with opts (", name=value")
// added, for files whose timestamp column has DuckDB type tsType: one in
// nanoseconds is floored to the microsecond (query.MicrosSQL). Hive partitioning is off (#426): DuckDB turns it on by itself for
// a file under a folder named like host=web-1, and then answers web-1 for
// the file's own host column.
func readParquet(paths []string, opts, tsType string) string {
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = "'" + escape(p) + "'"
	}
	src := "read_parquet([" + strings.Join(quoted, ", ") + "], hive_partitioning=false" + opts + ")"
	if micros := query.MicrosSQL(tsType); micros != "" {
		src = `(SELECT * REPLACE (` + micros + ` AS "timestamp") FROM ` + src + ")"
	}
	return src
}

var globEscaper = strings.NewReplacer("*", "[*]", "?", "[?]", "[", "[[]")

// duckPath is what to give DuckDB for it to open the file at the absolute
// path, and no other. DuckDB takes a path holding *, ? or [ for a pattern:
// segment[1].parquet would read segment1.parquet (#414). DuckDB's own
// glob() tells which form names this file alone, as every function that
// takes a path finds its files the same way:
//
//   - the path with its pattern characters in brackets. It finds nothing
//     under a folder that cannot be listed, and the wrong file or none for
//     a path with a backslash, where DuckDB splits a pattern on every OS;
//   - the path as it is. As a pattern that matches nothing, DuckDB takes
//     it for the file's literal name.
//
// A path neither form works for is refused.
func (r *Reader) duckPath(ctx context.Context, path string) (string, error) {
	if !hasGlobMeta(path) {
		return path, nil
	}
	for _, form := range []string{globEscaper.Replace(path), path} {
		only, err := r.findsOnly(ctx, form, path)
		if err != nil {
			return "", &InputError{Path: path, Msg: "finding the file: " + duckReason(err)}
		}
		if only {
			return form, nil
		}
	}
	return "", &InputError{Path: path, Msg: "the *, ? or [ in this path makes it match other files; " +
		"rename the file or folder, or read it through a link with a plain name in a folder with a plain path"}
}

// findsOnly reports whether pattern finds the file at path and no other.
func (r *Reader) findsOnly(ctx context.Context, pattern, path string) (bool, error) {
	rows, err := r.conn.Conn().QueryContext(ctx, "SELECT file FROM glob('"+escape(pattern)+"') LIMIT 2")
	if err != nil {
		return false, err
	}
	defer rows.Close()
	n, same := 0, false
	for rows.Next() {
		var file string
		if err := rows.Scan(&file); err != nil {
			return false, err
		}
		n++
		same = file == path
	}
	return n == 1 && same, rows.Err()
}

// rowNumberColumn is the column DuckDB's file_row_number option adds.
const rowNumberColumn = "file_row_number"

// positions is how a statement over the group's files tells where a row
// is: the name to give DuckDB's filename column, the expressions for the
// row's place in its file and for ordering rows with one place, and the
// option the place needs.
//
// DuckDB refuses an added column the files already have, in any case
// (#426). The file name's column can have another name; file_row_number
// cannot. For files with a column of that name the place is the column's
// value when it is an integer, as in a file made with that option, and a
// hash of the row orders the rest. The place only orders the events of one
// microsecond, always the same way, so both passes of a CSV and a limit
// agree.
func (g *group) positions() (fileCol, row, tie, opt string) {
	types := g.files[0].types
	typeOf := func(name string) string {
		for c, t := range types {
			if strings.EqualFold(c, name) {
				return t
			}
		}
		return ""
	}
	for fileCol = "lp_file"; typeOf(fileCol) != ""; {
		fileCol += "_"
	}
	own := typeOf(rowNumberColumn)
	if own == "" {
		return fileCol, rowNumberColumn, "0::BIGINT", ", " + rowNumberColumn + "=true"
	}
	row = "0::BIGINT"
	if integerTypes[own] {
		row = "coalesce(TRY_CAST(" + rowNumberColumn + " AS BIGINT), -1)"
	}
	cols := append([]string{"message", "attributes", "service", "host", "level", "source"}, lineColumns[g.layout.SchemaVersion()]...)
	return fileCol, row, "(hash(" + strings.Join(cols, ", ") + ") >> 1)::BIGINT", ""
}

// integerTypes are the integers a Parquet file can hold.
var integerTypes = map[string]bool{
	"TINYINT": true, "SMALLINT": true, "INTEGER": true, "BIGINT": true,
	"UTINYINT": true, "USMALLINT": true, "UINTEGER": true, "UBIGINT": true,
}

// duckError is a DuckDB error with duckReason's text.
type duckError struct{ err error }

func (e duckError) Error() string { return duckReason(e.err) }
func (e duckError) Unwrap() error { return e.err }

// duckExtra starts what DuckDB adds after the reason of an error: the SQL,
// or advice on settings a user of read cannot change.
var duckExtra = regexp.MustCompile(`\n\n(LINE \d+:|Possible solutions:)`)

// duckReason is a DuckDB error's text up to duckExtra. The reason can hold
// newlines, from a file's name, so it is not cut at the first one, and
// the last match counts.
func duckReason(err error) string {
	s := err.Error()
	if m := duckExtra.FindAllStringIndex(s, -1); m != nil {
		s = s[:m[len(m)-1][0]]
	}
	return strings.TrimRight(s, "\n")
}

func (r *Reader) segmentFiles() []segmentFile {
	out := make([]segmentFile, len(r.files))
	for i, f := range r.files {
		out[i] = f.segmentFile
	}
	return out
}

func escape(s string) string { return strings.ReplaceAll(s, "'", "''") }
