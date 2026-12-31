package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	driver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A sealed statement's need (#173). DuckDB decodes a body column a
// vector at a time per thread, and the vector's buffers follow the
// largest column chunk in the file: n = 16MiB + Σ k_c × (nextpow2(u_c) +
// nextpow2(z_c)) over the body columns the statement reads, with u_c and
// z_c the largest uncompressed and compressed chunk of column c in the
// footer. k is 1 for a column only filtered on as text, 2 for one in
// the select list, 4 for JSON over attributes.

// Body columns. colRaw also stands for the line column of a version 2
// file, rest (#143): a readSet and a footer's chunks name the line
// column by it whatever the file calls it.
const (
	colMessage    = "message"
	colRaw        = "raw"
	colAttributes = "attributes"
	colTimestamp  = "timestamp"
)

// Read factors.
const (
	readFilter = 1
	readSelect = 2
	readJSON   = 4
)

// colLines is not a column: a readSet holds under it the number of
// conditions on raw that are answered from a version 2 file's message
// and rest (#394), which the set then reads as filters.
const colLines = "(lines)"

// colMaskOnly is not a column either: a readSet holds it when the
// statement's filter is conditions on raw alone, all answered by the
// function, and it has no free text, so that message and rest are read
// by nothing but the function (footer.maskNeed).
const colMaskOnly = "(mask only)"

// pseudo reports whether c is an entry of a readSet that is no column.
func pseudo(c string) bool { return c == colLines || c == colMaskOnly }

// lines marks r as answering n more conditions on raw.
func (r readSet) lines(n int) readSet {
	r = r.add(colRaw, readFilter).add(colMessage, readFilter)
	r[colLines] += n
	return r
}

const needBase = int64(16) << 20

// readSet is the body columns a statement reads, with each one's k. When
// a column has more than one role the largest k wins.
type readSet map[string]int

func (r readSet) add(col string, k int) readSet {
	if r == nil {
		r = readSet{}
	}
	if k > r[col] {
		r[col] = k
	}
	return r
}

func (r readSet) union(o readSet) readSet {
	// colMaskOnly holds for the union only when neither side tests
	// message or rest as a filter of its own.
	tests := func(s readSet) bool {
		return s[colMaskOnly] == 0 && (s[colMessage] == readFilter || s[colRaw] == readFilter)
	}
	drop := tests(r) || tests(o)
	for c, k := range o {
		r = r.add(c, k)
	}
	if drop {
		delete(r, colMaskOnly)
	}
	return r
}

// readsBody reports whether the set reads message or raw.
func (r readSet) readsBody() bool { return r[colMessage] > 0 || r[colRaw] > 0 }

// readsJSON reports whether the set runs JSON over attributes.
func (r readSet) readsJSON() bool { return r[colAttributes] >= readJSON }

// fetchReads is every body at k = 2: a fetch's or a full-row select
// list's.
func fetchReads() readSet {
	return readSet{colMessage: readSelect, colRaw: readSelect, colAttributes: readSelect}
}

// reads is the body columns the clause reads on a segment with the
// given layout: the search reads message and raw (k = 1), a core text
// filter its column (k = 1), and an attribute filter attributes (k = 4)
// unless the layout stores the field's promoted column.
func (w *segmentWhere) reads(layout Layout) readSet {
	var r readSet
	if w.search {
		r = r.add(colMessage, readFilter).add(colRaw, readFilter)
	}
	r = r.union(nodeReads(w.filter, w.promoted, layout))
	if layout.SchemaVersion() < SchemaV2 || !readsRaw(w.filter) {
		return r
	}
	// The conditions on raw that the function answers (#394), from the
	// clause the statement runs: what it reads is what is counted.
	c, err := w.forLayout(layout)
	if err != nil {
		return r.lines(1)
	}
	if n := len(c.mask); n > 0 {
		r = r.add(colRaw, readFilter)
		r[colLines] = n
		if maskReadsMessage(c.mask, layout) {
			r = r.add(colMessage, readFilter)
		}
		// The filter is conditions on raw alone, every one of them the
		// function's: that is what maskNeed was measured on. A
		// condition on another column reads that column too, and one
		// on raw that the clause compares with rest is no reference to
		// the function's columns. Leaves that hold one condition are
		// as many references and one column, which is what is charged.
		if raw, all := rawLeaves(w.filter); !w.search && raw == all && c.maskRefs == raw {
			r[colMaskOnly] = 1
		}
	}
	return r
}

// rawLeaves is the number of n's leaves on raw that readsRaw counts,
// and of all its leaves. Each compiles to at most one reference to a
// column of the function (Compiled.maskRefs).
func rawLeaves(n Node) (raw, all int) {
	switch x := n.(type) {
	case Group:
		for _, ch := range x.Children {
			r, a := rawLeaves(ch)
			raw, all = raw+r, all+a
		}
	case Leaf:
		all = 1
		if readsRaw(x) {
			raw = 1
		}
	}
	return raw, all
}

// readsRaw reports whether n holds a filter that compares raw.
func readsRaw(n Node) bool {
	switch x := n.(type) {
	case Group:
		return slices.ContainsFunc(x.Children, readsRaw)
	case Leaf:
		return x.Field == colRaw && x.Op != OpExists
	}
	return false
}

func nodeReads(n Node, promoted promote.Snapshot, layout Layout) readSet {
	var r readSet
	switch x := n.(type) {
	case Group:
		for _, c := range x.Children {
			r = r.union(nodeReads(c, promoted, layout))
		}
	case Leaf:
		switch {
		case x.Op == OpSearch:
			// A search leaf reads both, as the top-level search does.
			r = r.add(colMessage, readFilter).add(colRaw, readFilter)
		case x.Field == colMessage || x.Field == colRaw:
			// A filter on raw of a version 2 segment reads rest, and
			// the message when its conditions do (segmentWhere.reads).
			r = r.add(x.Field, readFilter)
		case strings.HasPrefix(x.Field, AttributePrefix):
			if f, ok := promoted.Lookup(x.Field); ok && layout[f.Name] == f.Type.SQLType() {
				return r
			}
			r = r.add(colAttributes, readJSON)
		}
	}
	return r
}

// facetReads is what a facet statement on field reads beyond its
// filter: attributes at k = 4 unless the field is a promoted column of
// the layout; message and raw at k = 2 (not run, section 6).
func facetReads(field string, promoted promote.Snapshot, layout Layout) readSet {
	switch {
	case field == colMessage || field == colRaw:
		return readSet{field: readSelect}
	case strings.HasPrefix(field, AttributePrefix):
		if f, ok := promoted.Lookup(field); ok && layout[f.Name] == f.Type.SQLType() {
			return nil
		}
		return readSet{colAttributes: readJSON}
	}
	return nil
}

// footer is what a sealed file's footer says: its promoted columns and,
// per body column, the largest chunk, uncompressed and compressed.
type footer struct {
	// key is the cache key of the file the footer was read from.
	key    string
	layout Layout
	chunks map[string][2]int64
	// perRow is each column's bytes a row: its largest uncompressed
	// chunk over the chunk's rows, the largest of the row groups (#240).
	perRow    map[string]int64
	rowGroups int
	rows      int64
	// lineMax is the largest line_bytes of a version 2 file's statistics,
	// 0 unless they give one for every row group that may hold any, and
	// splitNone that every row group's message_at is all NULL or below 0
	// by its statistics, so that the file holds whole lines only
	// (lineLimit, #394).
	lineMax   int64
	splitNone bool
	// footerBytes is the footer's length on disk (#304), from a checked
	// tail: DuckDB reads it into one buffer under memory_limit.
	footerBytes int64
	// stats is the file's column statistics, which rule a statement's
	// file out (#305).
	stats *FileStats
	// splitFrom is the smallest message_at of a version 2 file's split
	// rows by its statistics, the largest offset there is when it holds
	// none, and splitFromOK whether the footer proves it: the file was
	// written by a DuckDB Logpond seals with, message_at is an INTEGER
	// stored as INT32, and every row group with a split row has its
	// smallest offset. A range on raw then compares rest alone
	// (Layout.splitFrom, #394).
	splitFrom   int64
	splitFromOK bool
	// wholeClaim is splitNone of a file that searches can read, whoever
	// wrote it, whatever integer message_at is and whichever other
	// columns are cast, and wholeRefuted is set once a statement found a
	// split row in it all the same (judgeRead).
	wholeClaim, wholeRefuted bool
	// restLast is set when the file stores rest after message, as
	// Logpond writes them, so that a scan of both reads rest's pages
	// last (maskNeed).
	restLast bool
	// wrong is why searches cannot read the file, or "" (#411). refused is
	// what an import refuses it for: wrong, or the columns that casts give
	// a type searches can read, and those missing that adds fill in.
	wrong, refused string
	casts, adds    []string
	// stat is the state the file was in when any of these is set, so that
	// one put right in place is read again.
	stat string
	// jsonCast is set once attributes was found to hold text that is not
	// JSON, and until is when a file whose data could not be read is
	// tried again (#425).
	jsonCast bool
	until    time.Time
}

// readNeed is a statement of need n's one-thread need with its file's
// footer, which DuckDB reads under memory_limit (#304).
func (f *footer) readNeed(n int64) int64 { return addNeed(n, f.footerBytes) }

// tooLarge reports whether a statement of need n cannot be read in a
// pool of limit: its need with the footer is over it. The footer's
// parsed copy is not counted here (the user's decision on #304): a file
// whose copy does not fit beside the statement is read with it outside
// the pool, as before.
func (f *footer) tooLarge(n, limit int64) bool { return f.readNeed(n) > limit }

// need is n for a statement with reads r, in bytes, on one thread:
// needBase and k × (pow2(u) + pow2(z)) a column, plus, for a column read
// only by a filter (k = 1), one vector of its decoded strings
// (vectorBytes). The vector term is from the 32KB droplet probe (#173
// review): a term filter over 12 row groups of 2,048 32KB rows ran out
// at 320MiB on one thread and 640MiB on two, where the chunk terms give
// 272MiB a thread. Selects (k = 2) and JSON (k = 4) already count each
// chunk more than once, and every measured row of them fit.
//
// A statement that reads every column only as a filter (a keys query,
// the facets, the histogram, the count) counts two vectors of its
// widest column instead (#269): the filter tests LOWER of the vector, a
// copy as large as the vector, so two vectors of the column being
// tested are live at once. One vector of each column covered that
// when message and raw are both wide, and fell about 56MiB a thread
// short at 32KB when only raw is, on events whose bulk is attributes:
// the probe's filter ran out at 320MiB on one thread, 640MiB on two and
// 960MiB on three, where the need was 272MiB.
//
// A statement that reads its columns only as filters and whose message
// and rest are read by the function alone (colMaskOnly, #394) is
// counted by maskNeed, from what such statements were measured to need.
func (f *footer) need(r readSet) int64 {
	n := needBase
	var vectors, widest int64
	filterOnly := true
	for c, k := range r {
		if pseudo(c) {
			continue
		}
		ch := f.chunks[c]
		n = addNeed(n, mulNeed(addNeed(pow2(ch[0]), pow2(ch[1])), int64(k)))
		switch k {
		case readFilter:
			vectors = addNeed(vectors, f.vectorBytes(ch[0]))
			widest = max(widest, ch[0])
		default:
			filterOnly = false
		}
	}
	if filterOnly && r[colMaskOnly] != 0 && !f.converts(r) {
		return f.maskNeed(r)
	}
	if filterOnly {
		vectors = mulNeed(f.vectorBytes(widest), 2)
	}
	return addNeed(addNeed(n, vectors), f.rebuilt(r))
}

// converts reports whether message or rest is of another type in the
// file and is read by r: the cast makes a text of its own of every value,
// which maskNeed was not measured with.
func (f *footer) converts(r readSet) bool {
	return slices.ContainsFunc(f.casts, func(c string) bool {
		return r[colMessage] > 0 && strings.HasSuffix(c, ` AS "`+colMessage+`"`) ||
			r[colRaw] > 0 && strings.HasSuffix(c, ` AS "`+colRest+`"`)
	})
}

// maskMargin is what maskNeed adds to what DuckDB was measured to need.
const maskMargin = int64(2) << 20

// maskResults is about what a condition on raw takes for a row of a
// vector outside DuckDB's memory_limit: its character of the function's
// result as a text of its own, and the column made of it.
const maskResults = 40

// maskNeed is need for a statement that reads its columns only as
// filters, message and rest by the function alone (colMaskOnly). No
// filter of such a statement lowers a vector, and the function reads
// the texts where DuckDB holds them, so it is counted what it was
// measured to take, the larger of two:
//
// What DuckDB needs under memory_limit: two pages of each column, as
// the scan holds them when it goes from one row group to the next
// (peak), the compressed page of the column read last, maskMargin, and
// what the function takes (rebuilt). The smallest memory_limit that
// answered a count on one thread, found to 1MiB on bench-a for hours of
// 20,000 to 100,000 events, was at most 1.4MB over the first two terms
// on every set: 53.3MB on mixed 4KB events, 105.6MB on mixed 8KB,
// 206.9MB on mixed 16KB, 109.7MB and 219.4MB on 8KB and 16KB events
// that do not compress, 411.6MB on an hour with messages of 4MB in it,
// and 76.3MB on 8KB whole lines, with one condition and with 200.
// need's own terms gave 113MB for the 8KB hour, which the default pool
// of 109MB then left out, and 205MB and 400MB for the 16KB hour and the
// one with 4MB messages, which ran out of memory in a pool between that
// and what they take.
//
// What the process takes: needBase, the bytes of two chunks of each
// column and its compressed chunk, the function's, and maskResults a
// condition a row. A page's buffer is a power of two that the chunk
// does not fill, so this is the smaller of the two unless the chunks
// are near a power of two or the conditions are many. One such count
// took the process 15.7 to 22.8MB over the bytes of its chunks on the
// same sets (51 to 130MiB over what it held idle), and 200 conditions
// took 13 to 15MiB more than one.
//
// The column read last is rest in a file that stores it after message,
// as Logpond does (restLast). A file in another order is counted its
// largest compressed page.
func (f *footer) maskNeed(r readSet) int64 {
	var pages, z, process int64
	for c := range r {
		if pseudo(c) {
			continue
		}
		ch := f.chunks[c]
		pages = addNeed(pages, mulNeed(pow2(ch[0]), 2))
		z = max(z, pow2(ch[1]))
		process = addNeed(process, addNeed(mulNeed(ch[0], 2), ch[1]))
	}
	if _, rest := r[colRaw]; rest && f.restLast {
		z = pow2(f.chunks[colRaw][1])
	}
	limit := addNeed(addNeed(pages, z), maskMargin)
	process = addNeed(addNeed(needBase, process), mulNeed(vectorSize, mulNeed(maskResults, int64(r[colLines]))))
	return addNeed(max(limit, process), f.rebuilt(r))
}

// rebuilt is what answering the conditions on raw of reads r takes on
// one thread beside the columns, 0 when r has none: the buffer the
// function builds a split row's line in, one line at a time
// (lineLimit), and its result for a vector of rows, a byte a condition
// in a text of 16 bytes a row. Nothing is counted for copies of the
// columns: the function reads message and rest where DuckDB holds them
// (line_mask.go), which the memory tests of #394 hold DuckDB to.
func (f *footer) rebuilt(r readSet) int64 {
	conds := r[colLines]
	if conds == 0 {
		return 0
	}
	result := mulNeed(vectorSize, int64(16+conds))
	if r[colMessage] == 0 {
		// No condition reads a message (maskReadsMessage), so no line
		// is built: the function compares the bytes of rest.
		return result
	}
	return addNeed(f.lineCharge(), result)
}

// lineLimit is the longest line a split row of the file can have, which
// the function is held to (duckdb.ErrLineTooLong), so that a footer
// that says too little fails the statement and takes no memory. It is
// the largest line_bytes of the statistics, and no more than the line
// of the largest rest and message a chunk can hold: a message is at
// most six times as long in a line, in quotes. A file from elsewhere
// may hold no line_bytes, and then the chunks alone bound it. A file
// whose columns are cast as they are read (#411) holds other bytes
// than the function is given, a number's digits or a byte written out,
// so its bound is eight times that and a megabyte. A file whose
// message_at are all NULL holds no split row, and its limit is a byte.
func (f *footer) lineLimit() int64 {
	if f.splitNone {
		return 1
	}
	bound := addNeed(addNeed(f.chunks[colRaw][0], mulNeed(f.chunks[colMessage][0], 6)), 2)
	if len(f.casts) > 0 || len(f.adds) > 0 {
		bound = addNeed(mulNeed(bound, 8), 1<<20)
	}
	if f.lineMax > 0 {
		return min(f.lineMax, bound)
	}
	return bound
}

// splitFound is f once a statement met a split row in it, where its
// statistics say that it holds whole lines only (judgeRead): nothing
// goes by those statistics any more, so a filter on raw reads the
// messages, and its lines are held to, and charged, what the chunks
// can hold.
func (f *footer) splitFound() *footer {
	nf := *f
	nf.wholeRefuted, nf.wholeClaim, nf.splitNone = true, false, false
	nf.layout = f.layout.withoutWhole()
	if nf.layout.SchemaVersion() >= SchemaV2 {
		nf.layout[layoutLineLimitKey] = strconv.FormatInt(nf.lineLimit(), 10)
	}
	return &nf
}

// lineCharge is what lineLimit's buffer takes: nothing in a file of
// whole lines.
func (f *footer) lineCharge() int64 {
	if f.splitNone {
		return 0
	}
	return f.lineLimit()
}

// peak is a statement's one-thread peak at a row-group boundary, when it
// is over the statement's need and the statement reads a column only as
// a filter (k = 1); 0 otherwise (#359). DuckDB decodes a page into a
// buffer of the next power of two over its size and its PLAIN strings
// point into that buffer, and the previous row group's pages are still
// held when the next group's are decoded, so at the boundary a thread
// holds two pages of each filter column, plus the compressed buffer of
// the page it reads. A sealed chunk is one page up to 100MiB, so
// pow2(u) is the page buffer; over that, and for dictionary-encoded
// columns, peak is an upper bound. Columns read for output (k = 2) or as
// JSON (k = 4) already count two pages or more, and keep need's terms.
// On the one-thread 32KB hour (63-71MB chunks) the count ran out at
// 528.5MiB with four 128MiB pages live and read at 560.5MiB, where need
// is 464MiB.
func (f *footer) peak(r readSet) int64 {
	p := needBase
	var z int64
	filter := false
	for c, k := range r {
		if pseudo(c) {
			continue
		}
		ch := f.chunks[c]
		if k == readFilter {
			filter = true
			p = addNeed(p, mulNeed(pow2(ch[0]), 2))
			z = max(z, pow2(ch[1]))
		} else {
			p = addNeed(p, mulNeed(addNeed(pow2(ch[0]), pow2(ch[1])), int64(k)))
		}
	}
	p = addNeed(addNeed(p, z), f.rebuilt(r))
	if !filter || p <= f.need(r) {
		return 0
	}
	return p
}

// vectorRoom is the memory_limit of a statement of need n with reads r
// on one thread with the whole pool, limit: limit less its string
// vectors, which DuckDB allocates outside memory_limit, when that still
// leaves more than the need with the footer, else limit. It applies to a
// retry and to a first try whose peak the pool clamped (#359), but only
// where the vectors are smaller than the gap between the need and the
// pool: a vector is a whole chunk when a row group has at most 2,048
// rows, so on the 8KB and 32KB files measured (t1, d4c) a clamped first
// try still runs at the whole pool.
func (f *footer) vectorRoom(limit int64, r readSet, n int64) int64 {
	if l := limit - f.vectors(r); l > f.readNeed(n) {
		return l
	}
	return limit
}

// vectors is about what one thread's string vectors hold for reads r,
// every column read: DuckDB allocates a vector's string heap outside its
// memory_limit, which is what took a whole-pool retry's peak RSS past
// the 32KB pool (#173 review).
func (f *footer) vectors(r readSet) int64 {
	var v int64
	for c := range r {
		if pseudo(c) {
			continue
		}
		v = addNeed(v, f.vectorBytes(f.chunks[c][0]))
	}
	// The rebuilt lines are outside memory_limit too: the function's
	// result and Go's copies.
	return addNeed(v, f.rebuilt(r))
}

// maxRowBytes is the most a column's bytes a row count as: more than any
// pool holds.
const maxRowBytes = 1 << 40

// vectorSize is DuckDB's STANDARD_VECTOR_SIZE, the rows a scan decodes
// at a time.
const vectorSize = 2048

// vectorBytes is about what one vector of a column whose largest chunk
// is u bytes holds: u over the row group's rows, times vectorSize, at
// most u. A footer without row counts gives 0.
func (f *footer) vectorBytes(u int64) int64 {
	if f.rowGroups <= 0 || f.rows <= 0 {
		return 0
	}
	per := f.rows / int64(f.rowGroups)
	if per <= vectorSize {
		return u
	}
	// Rounded up to a whole byte a row only where the product would
	// overflow.
	if u > maxNeed/vectorSize {
		return mulNeed(u/per+1, vectorSize)
	}
	return u * vectorSize / per
}

// eventBytes is about how large the file's events are: its largest raw
// chunk over the rows of a row group. A version 2 file stores a split
// row's line as its message and its rest, so both chunks count: no more
// than the file's longest split line where its footer gives one, or a
// rest if that is longer, since a whole-line row holds its message
// twice. A file of whole lines counts its rest alone.
func (f *footer) eventBytes() int64 {
	if f.rowGroups <= 0 || f.rows <= 0 {
		return 0
	}
	per := f.rows / int64(f.rowGroups)
	if per <= 0 {
		return 0
	}
	rest := f.chunks[colRaw][0] / per
	if f.layout.SchemaVersion() < SchemaV2 || f.splitNone {
		return rest
	}
	n := addNeed(f.chunks[colRaw][0], f.chunks[colMessage][0]) / per
	if f.lineMax > 0 {
		n = min(n, max(f.lineMax, rest))
	}
	return n
}

// maxNeed is where every size worked out from a footer's stops. A
// footer can claim sizes up to 2^63 (#411): one that overflowed would come
// out small or negative, and the statement would run as if it needed
// nothing.
const maxNeed = int64(1) << 62

// addNeed and mulNeed are a + b and a × b of sizes, at least 0 and at most
// maxNeed.
func addNeed(a, b int64) int64 {
	a, b = max(a, 0), min(max(b, 0), maxNeed)
	if a > maxNeed-b {
		return maxNeed
	}
	return a + b
}

func mulNeed(a, b int64) int64 {
	a, b = max(a, 0), max(b, 0)
	if b > 0 && a > maxNeed/b {
		return maxNeed
	}
	return a * b
}

// pow2 is the smallest power of two at least n (0 for n <= 0), and at
// most maxNeed.
func pow2(n int64) int64 {
	if n <= 0 {
		return 0
	}
	p := int64(1)
	for p < n && p < maxNeed {
		p <<= 1
	}
	return p
}

// SealedNeed is a sealed file's one-thread need for a statement that
// selects every body (a search fetch or an export), and the file's
// row groups, read from its footer on db. internal/reader sizes its
// limit with it.
func SealedNeed(ctx context.Context, db *sql.DB, path string) (need int64, rowGroups int, err error) {
	f, err := readFooterFor(ctx, db, path, false)
	if err != nil {
		return 0, 0, err
	}
	if f.splitNone && !wholeLinesOnly(ctx, db, path) {
		// Nothing holds the reader's lines to a length, and nothing
		// runs its statement again: the line's buffer is charged unless
		// the rows themselves say that there is none to build.
		f.splitNone = false
	}
	r := fetchReads().add(colAttributes, readJSON)
	if f.layout.SchemaVersion() >= SchemaV2 {
		// Whatever the query: it may hold as many conditions on raw as
		// a filter can (#394).
		r = r.lines(MaxConditions)
	}
	return f.need(r), f.rowGroups, nil
}

// wholeLinesOnly reports whether every row of the version 2 file at path
// has a message_at that is NULL or below 0 (wholeAtSQL), from the rows and
// not from the footer. It reads that one column, which holds next to
// nothing in such a file. The hash and the text keep DuckDB from answering
// from the column's statistics. A file that cannot be read has not shown
// it.
func wholeLinesOnly(ctx context.Context, db *sql.DB, path string) bool {
	var split int64
	q := `SELECT count_if(hash(message_at) <> hash(NULL) AND NOT coalesce(starts_with(CAST(message_at AS VARCHAR), '-'), false)) FROM read_parquet('` + escapeSingleQuotes(path) + `', hive_partitioning = false)`
	return db.QueryRowContext(ctx, q).Scan(&split) == nil && split == 0
}

// readFooter reads a Parquet's schema and per-column chunk maxima.
func readFooter(ctx context.Context, db *sql.DB, path string) (*footer, error) {
	return readFooterFor(ctx, db, path, true)
}

// readFooterFor is readFooter that leaves out, without statement, what
// only a compiled statement asks for: where the split rows start their
// message, which takes another read of the footer.
func readFooterFor(ctx context.Context, db *sql.DB, path string, statement bool) (*footer, error) {
	f := &footer{layout: Layout{}, chunks: map[string][2]int64{}, perRow: map[string]int64{}}
	var columns []FileColumn
	src := escapeSingleQuotes(path)
	rows, err := db.QueryContext(ctx, "DESCRIBE SELECT * FROM read_parquet('"+src+"')")
	if err != nil {
		return nil, fmt.Errorf("reading segment schema: %w", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		rows.Close()
		return nil, err
	}
	message := false
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scanning segment schema: %w", err)
		}
		name, _ := vals[0].(string)
		typ, _ := vals[1].(string)
		columns = append(columns, FileColumn{name, typ})
		switch asciiLower(name) {
		case colMessage:
			message = true
			// Not yet followed by rest.
			f.restLast = false
		case colRest:
			f.restLast = message
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	types := columnTypes(columns)
	f.layout = LayoutOf(types)
	if err := f.judgeColumns(ctx, db, src, types); err != nil {
		return nil, err
	}
	line := f.layout.lineColumn()
	// One query for all of it: each reads the whole footer again.
	q := `SELECT path_in_schema, max(total_uncompressed_size), max(total_compressed_size), count(DISTINCT row_group_id), max(row_group_num_rows),
		least(max(ceil(total_uncompressed_size / greatest(row_group_num_rows, 1))), 1e15)::BIGINT, ` + numberStatsAggs + `, ` + fileStatsAggs + `
		FROM parquet_metadata('` + src + `') GROUP BY path_in_schema, column_id ORDER BY column_id`
	mrows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("reading segment footer: %w", err)
	}
	defer mrows.Close()
	var paths []string
	var sizes []leafSizes
	var numbers []numberStats
	var rules []fileStatsRow
	var perGroups []int64
	for mrows.Next() {
		var name string
		var u, z, groups, perGroup, perRow int64
		var ns numberStats
		var sr fileStatsRow
		if err := mrows.Scan(append(append([]any{&name, &u, &z, &groups, &perGroup, &perRow}, ns.dest()...), sr.dest()...)...); err != nil {
			return nil, fmt.Errorf("scanning segment footer: %w", err)
		}
		paths, sizes = append(paths, name), append(sizes, leafSizes{u: u, z: z, perRow: perRow})
		numbers, rules, perGroups = append(numbers, ns), append(rules, sr), append(perGroups, perGroup)
		if int(groups) > f.rowGroups {
			f.rowGroups = int(groups)
		}
	}
	if err := mrows.Err(); err != nil {
		return nil, err
	}
	of, err := leafColumns(ctx, db, src, columns, paths)
	if err != nil {
		return nil, err
	}
	stats := newStatsBuilder(types)
	stats.addLeaves(of, rules)
	known := of != nil
	if !known {
		// Charged by what the paths say.
		for _, p := range paths {
			top, _, _ := strings.Cut(p, ", ")
			of = append(of, top)
		}
	}
	var at, lines numberStats
	for i, column := range of {
		name := column
		if !strings.HasPrefix(name, AttributePrefix) {
			name = asciiLower(name)
		}
		if known && name == asciiLower(paths[i]) {
			switch name {
			case colMessageAt:
				at = numbers[i]
				at.name, at.found = column, true
			case colLineBytes:
				lines = numbers[i]
			}
		}
		if name == colTimestamp {
			f.rows = mulNeed(perGroups[i], int64(f.rowGroups))
		}
		body, l := name, sizes[i]
		if name == line {
			body = colRaw
		}
		if name == line || name == colMessage || name == colAttributes {
			// A nested column is all its leaves.
			c := f.chunks[body]
			f.chunks[body] = [2]int64{addNeed(c[0], l.u), addNeed(c[1], l.z)}
		}
		// Facets add up the widths of their columns.
		f.perRow[name] = min(addNeed(f.perRow[name], l.perRow), maxRowBytes)
	}
	if f.layout.SchemaVersion() >= SchemaV2 && lines.open == 0 {
		f.lineMax = max(lines.most.Int64, 0)
	}
	v2 := f.layout.SchemaVersion() >= SchemaV2 && f.wrong == ""
	f.splitNone = v2 && at.found && at.notBelow == 0
	if v2 && at.bare {
		// A column without a type holds no value and, as pyarrow writes
		// it, no statistics that say so.
		null, err := untyped(ctx, db, src, []string{colMessageAt})
		if err != nil {
			return nil, err
		}
		f.splitNone = null[colMessageAt]
	}
	f.wholeClaim = f.splitNone
	var splitFrom int64
	splitFromOK := false
	if statement && at.name == colMessageAt && types[colMessageAt] == "INTEGER" && types[colRest] == "VARCHAR" && at.intBad == 0 {
		switch {
		case at.valued == 0:
			// Every row group is all NULL: whole lines only.
			splitFrom, splitFromOK = math.MaxInt32, true
		case at.least32.Valid:
			splitFrom, splitFromOK = at.least32.Int64, true
		}
	}
	createdBy := ""
	if hasDouble(types) || splitFromOK {
		if createdBy, err = readCreatedBy(ctx, db, src); err != nil {
			return nil, err
		}
	}
	f.stats = stats.done(createdBy)
	if splitFromOK && v2 && len(f.casts) == 0 && len(f.adds) == 0 && trustedNumbers[createdBy] {
		f.splitFrom, f.splitFromOK = splitFrom, true
	}
	return f, nil
}

// leafSizes is the sizes of one leaf of a file's columns: its largest
// chunk, uncompressed and compressed, and its bytes a row.
type leafSizes struct{ u, z, perRow int64 }

// numberStats is what the footer says of message_at or line_bytes.
type numberStats struct {
	// name is DuckDB's name of the column, and found whether the file
	// has it.
	name  string
	found bool
	// most is the largest value of any row group whose statistics give
	// one, and least32 the smallest of an INT32 column.
	most, least32 sql.NullInt64
	// valued counts the row groups that are not known to be all NULL,
	// open those of them without a largest value, intBad those without a
	// smallest INT32, and notBelow those that may hold a value of 0 or
	// more. bare is set when no row group has any statistics.
	valued, open, intBad, notBelow int64
	bare                           bool
}

// numberStatsAggs is the aggregates of numberStats, for message_at and
// line_bytes in any case: the CASE keeps the casts off the statistics of
// the other columns, as in fileStatsAggs. A file can have more columns of
// either name; leafColumns tells which one a statement reads.
var numberStatsAggs = strings.NewReplacer(
	"NUMBER", "lower(path_in_schema) IN ('"+colMessageAt+"', '"+colLineBytes+"')",
	"ALLNULL", allNullGroup,
).Replace(`max(CASE WHEN NUMBER THEN TRY_CAST(stats_max_value AS BIGINT) END),
		min(CASE WHEN NUMBER AND type = 'INT32' THEN TRY_CAST(stats_min_value AS BIGINT) END),
		count_if(CASE WHEN NUMBER THEN NOT ALLNULL ELSE false END),
		count_if(CASE WHEN NUMBER THEN NOT ALLNULL AND TRY_CAST(stats_max_value AS BIGINT) IS NULL ELSE false END),
		count_if(CASE WHEN NUMBER AND type = 'INT32' THEN NOT ALLNULL AND TRY_CAST(stats_min_value AS BIGINT) IS NULL ELSE NUMBER END),
		count_if(CASE WHEN NUMBER AND type IN ('INT32', 'INT64') THEN NOT ALLNULL AND coalesce(TRY_CAST(stats_max_value AS BIGINT) >= 0, true) ELSE NUMBER END),
		bool_and(stats_null_count IS NULL AND stats_min_value IS NULL AND stats_max_value IS NULL)`)

func (s *numberStats) dest() []any {
	return []any{&s.most, &s.least32, &s.valued, &s.open, &s.intBad, &s.notBelow, &s.bare}
}

// footerCacheMax bounds the footer cache (and so the layouts).
const footerCacheMax = 4096

// footerReaderLimit is the footer instance's memory_limit, 16MB. A read
// of a footer that needs more (the footer plus 4MiB, the least limit
// measured) raises it to the footer plus 16MiB for that read (#304).
const footerReaderLimit int64 = 16_000_000

// footerRaisedHook, when set by a test, runs after the footer reader's
// limit was raised for a read, before the read.
var footerRaisedHook func()

// footerReadHook, when set by a test, runs just before each footer read
// on the footer reader.
var footerReadHook func()

// footerCache holds footers by path|sha256 (path|size|mtime without a
// hash), with the segment id each came from so a removal can drop it.
type footerCache struct {
	mu      sync.Mutex
	entries map[string]footerEntry
	// db is the small instance footers are read on, outside the pool:
	// opened on first use, one at a time.
	dbMu sync.Mutex
	db   *duckdb.Connection
}

type footerEntry struct {
	f  *footer
	id string
}

// footerKey is the cache key of segment s's file.
func footerKey(s catalog.Segment) (string, error) {
	path := s.LocalPath.String
	if s.ParquetSHA256.Valid && s.ParquetSHA256.String != "" {
		return path + "|" + s.ParquetSHA256.String, nil
	}
	st, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s|%d|%d", path, st.Size(), st.ModTime().UnixNano()), nil
}

// errSegmentGone is the answer for a sealed segment whose local file
// is gone: it is skipped as removed.
var errSegmentGone = errors.New("segment removed")

// footerOf returns segment s's footer, or its *WrongColumnsError, from
// the cache or read on the footer instance. A miss holds the segment for
// the read only.
func (e *Executor) footerOf(ctx context.Context, s catalog.Segment) (*footer, error) {
	key, err := footerKey(s)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, errSegmentGone
		}
		return nil, err
	}
	c := &e.footers
	if f, ok := c.lookup(key, s.LocalPath.String); ok {
		return f.searchable(s.ID)
	}
	release := e.acquireSegment(s.ID)
	defer release()
	if _, err := os.Stat(s.LocalPath.String); err != nil {
		if os.IsNotExist(err) {
			return nil, errSegmentGone
		}
		return nil, err
	}
	c.dbMu.Lock()
	// Requests that missed together wait here for one read: the first
	// puts the footer in the cache before it unlocks, so the rest find
	// it (#355).
	if f, ok := c.lookup(key, s.LocalPath.String); ok {
		c.dbMu.Unlock()
		return f.searchable(s.ID)
	}
	c.mu.Lock()
	_, changed := c.entries[key]
	delete(c.entries, key)
	c.mu.Unlock()
	if changed {
		// Put right in place: positions kept from the file before it are
		// not this one's.
		e.forgetMatches(s.ID)
	}
	if c.db == nil {
		db, err := duckdb.Open(ctx, "", duckdbBytes(footerReaderLimit))
		if err != nil {
			c.dbMu.Unlock()
			return nil, fmt.Errorf("opening footer reader: %w", err)
		}
		// DuckDB's external file cache keeps a file's footer after a read
		// (once the file is 10 seconds old), and a later read of the same
		// file pins that buffer while it allocates its own: about twice
		// the footer, which failed at 16MB for footers from about 7.6MiB
		// and at the raised limit for footers over 16MiB (#355). Off, the
		// reader holds nothing between reads. duckdb.Open already opens
		// every instance with it off (#356); the SET keeps this reader's
		// guarantee next to the code that depends on it.
		for _, stmt := range []string{"SET threads = 1", "SET GLOBAL enable_external_file_cache = false"} {
			if _, err := db.DB().ExecContext(ctx, stmt); err != nil {
				_ = db.Close()
				c.dbMu.Unlock()
				return nil, err
			}
		}
		c.db = db
	}
	// DuckDB reads the footer into one buffer under memory_limit: a
	// file whose footer is over the reader's limit cannot be read at
	// all (#304: 7,143 row groups, a 19.2MiB footer, against 16MB). The
	// least limit measured is the footer plus 4MiB; a footer that needs
	// more than 16MB is read at the footer plus 16MiB.
	// The footer of an import is looked at before DuckDB reads it: one
	// from an older version can be damaged, or end the process (#411).
	imported := s.State == catalog.StateRehydrated
	stat := statKey(s.LocalPath.String)
	fb, err := duckdb.ParquetFooterBytes(s.LocalPath.String)
	if imported && err == nil {
		err = segments.GuardParquetFooter(s.LocalPath.String, segments.StoredFooterBudget)
	}
	if wrong := guardProblem(err); skipsDamaged(s) && wrong != "" {
		defer c.dbMu.Unlock()
		return e.confirmDamaged(ctx, s, key, stat, wrong, err)
	}
	if err != nil {
		c.dbMu.Unlock()
		if os.IsNotExist(err) {
			return nil, errSegmentGone
		}
		return nil, fmt.Errorf("reading segment footer: %w", err)
	}
	raised := fb+4<<20 > footerReaderLimit
	if raised {
		if _, err := c.db.DB().ExecContext(ctx, "SET memory_limit = '"+duckdbBytes(fb+16<<20)+"'"); err != nil {
			c.closeReaderLocked()
			c.dbMu.Unlock()
			return nil, err
		}
		if footerRaisedHook != nil {
			footerRaisedHook()
		}
	}
	if footerReadHook != nil {
		footerReadHook()
	}
	f, err := readFooter(ctx, c.db.DB(), s.LocalPath.String)
	if raised {
		// Lowered even when the request was cancelled: a reader left at
		// a large footer's limit would keep it for every later read.
		if _, rerr := c.db.DB().ExecContext(context.WithoutCancel(ctx), "SET memory_limit = '"+duckdbBytes(footerReaderLimit)+"'"); rerr != nil {
			e.logger.Warn("footer reader could not lower its memory limit; closing it", "error", rerr)
			c.closeReaderLocked()
		}
	}
	if isErrorType(err, driver.ErrorTypeInternal, driver.ErrorTypeFatal) {
		// The instance is of no use to the next file.
		c.closeReaderLocked()
	}
	if skipsDamaged(s) && footerAtFault(ctx, err, imported) {
		defer c.dbMu.Unlock()
		return e.confirmDamaged(ctx, s, key, stat, damagedFooter, err)
	}
	if err != nil {
		c.dbMu.Unlock()
		return nil, err
	}
	if f.layout.SchemaVersion() >= SchemaV2 {
		f.layout[layoutLineLimitKey] = strconv.FormatInt(f.lineLimit(), 10)
	}
	if !imported {
		// Logpond wrote it: a column it lacks is an error, not a skip.
		f.wrong = ""
		if f.layout.SchemaVersion() >= SchemaV2 {
			f.layout[layoutOwnKey] = "1"
		}
		if f.splitFromOK {
			// And no row of it has an offset past its rest's end, which
			// the statistics cannot show for a file from elsewhere.
			f.layout[layoutSplitFromKey] = strconv.FormatInt(f.splitFrom, 10)
		}
	} else if f.wholeClaim {
		// A file from elsewhere that says it holds whole lines only: a
		// filter on raw reads no message, and fails on a row that has
		// one (duckdb.ErrRowSplit), after which the file is read as any
		// other from elsewhere.
		f.layout[layoutWholeKey] = "1"
	}
	f.footerBytes = fb
	f.key = key
	if f.refused != "" {
		f.stat = stat
	}
	defer c.dbMu.Unlock()
	c.keep(key, s.ID, f)
	return f.searchable(s.ID)
}

// lookup is the cached footer of the file at path, whose key is key.
func (c *footerCache) lookup(key, path string) (*footer, bool) {
	c.mu.Lock()
	ent, ok := c.entries[key]
	c.mu.Unlock()
	if !ok || ent.f.expired() || ent.f.stat != "" && ent.f.stat != statKey(path) {
		return nil, false
	}
	return ent.f, true
}

// statKey tells one state of the file at path from another, a copy put
// back with its size and time kept included (#425).
func statKey(path string) string {
	st, err := os.Stat(path)
	if err != nil {
		return "gone"
	}
	inode, changed := fileChange(st)
	return fmt.Sprintf("%d|%d|%d|%d", st.Size(), st.ModTime().UnixNano(), inode, changed)
}

// keepDamaged caches that segment id's file, with the stat given, cannot
// be read, and logs why once.
func (e *Executor) keepDamaged(id, key, stat, wrong string, cause error) (*footer, error) {
	e.logger.Warn("a segment's Parquet cannot be read; searches skip it", "id", id, "path", strings.SplitN(key, "|", 2)[0], "err", cause)
	f := &footer{key: key, wrong: wrong, stat: stat, until: time.Now().Add(unreadableFor)}
	e.footers.keep(key, id, f)
	return f.searchable(id)
}

// keep caches f, read from segment id's file, under key.
func (c *footerCache) keep(key, id string, f *footer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]footerEntry{}
	}
	if len(c.entries) >= footerCacheMax {
		// Random eviction: drop one entry; map order is random enough,
		// and rand picks how far in.
		skip := rand.IntN(len(c.entries))
		for k := range c.entries {
			if skip == 0 {
				delete(c.entries, k)
				break
			}
			skip--
		}
	}
	c.entries[key] = footerEntry{f: f, id: id}
}

// forgetFooters drops the cached footers of segment id, when it is
// removed.
func (e *Executor) forgetFooters(id string) {
	c := &e.footers
	c.mu.Lock()
	for k, ent := range c.entries {
		if ent.id == id {
			delete(c.entries, k)
		}
	}
	c.mu.Unlock()
}

// close closes the footer instance; a later footer read opens it again.
func (c *footerCache) close() {
	c.dbMu.Lock()
	c.closeReaderLocked()
	c.dbMu.Unlock()
}

// closeReaderLocked closes the footer instance, with dbMu held.
func (c *footerCache) closeReaderLocked() {
	if c.db != nil {
		_ = c.db.Close()
		c.db = nil
	}
}

// Close releases what the executor holds open between requests: the
// footer instance. It is called at shutdown; the executor stays usable.
func (e *Executor) Close() {
	e.footers.close()
	e.hcounts.close()
	e.times.close()
	if c := e.matchCache(); c != nil {
		c.flush()
	}
}
