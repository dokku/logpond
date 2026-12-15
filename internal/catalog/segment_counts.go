package catalog

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// #130: a sealed segment's events counted per minute and level, stored
// when it seals (or the first time a histogram needs them), so a
// histogram over sealed hours reads a few bytes a segment instead of
// its file. A row belongs to the file its hash names: it is used only
// while the segment's row still has that hash and row count, so every
// path that replaces a file (a seal, a rehydration, an import) leaves
// stale counts unused without having to remove them.

// segmentCountsMigration adds the table. One row a segment holds the
// encoded counts; deleting the segment's row deletes it.
func segmentCountsMigration() Migration {
	return Migration{
		Version: 10,
		Stmts: []string{
			`CREATE TABLE segment_counts (
    segment_id     TEXT PRIMARY KEY REFERENCES segments(id) ON DELETE CASCADE,
    parquet_sha256 TEXT NOT NULL,
    row_count      INTEGER NOT NULL,
    counts         BLOB NOT NULL,
    created_at     TIMESTAMP NOT NULL
)`,
		},
	}
}

// MaxCountLevels is the most distinct level values a segment's counts
// keep apart. A segment with more keeps per-minute totals only, which
// serve histograms with no filter but not ones on level.
const MaxCountLevels = 64

// MinuteCount is one group of a segment's events: those in one minute
// (epoch milliseconds divided by 60,000, as DuckDB's // computes it)
// with one level value.
type MinuteCount struct {
	Minute int64
	Level  sql.NullString
	Count  int64
}

// CountEntry is one stored group: a minute, an index into the
// segment's Levels (-1 when the counts are totals only), and a count.
type CountEntry struct {
	Minute int64
	Level  int
	Count  int64
}

// SegmentCounts are a segment's stored counts and the file they were
// counted from.
type SegmentCounts struct {
	SHA  string
	Rows int64
	// Levels are the distinct level values, null included; empty when
	// Totals is set.
	Levels []sql.NullString
	// Totals is set when the segment had more than MaxCountLevels
	// level values, so its entries are per-minute totals.
	Totals  bool
	Entries []CountEntry
}

// CountsBuilder gathers a segment's groups one at a time and keeps at
// most MaxCountLevels levels' worth of them: past that it keeps only
// per-minute totals, so a file with a free-form level never holds every
// group in memory.
type CountsBuilder struct {
	seen   map[sql.NullString]struct{}
	groups []MinuteCount
	totals map[int64]int64
}

// Add adds one group.
func (b *CountsBuilder) Add(g MinuteCount) {
	if b.totals != nil {
		b.totals[g.Minute] += g.Count
		return
	}
	if b.seen == nil {
		b.seen = map[sql.NullString]struct{}{}
	}
	b.seen[g.Level] = struct{}{}
	b.groups = append(b.groups, g)
	if len(b.seen) > MaxCountLevels {
		b.totals = map[int64]int64{}
		for _, x := range b.groups {
			b.totals[x.Minute] += x.Count
		}
		b.seen, b.groups = nil, nil
	}
}

// Counts returns the counts built so far, sorted by minute and level.
func (b *CountsBuilder) Counts() SegmentCounts {
	if b.totals == nil {
		return NewSegmentCounts(b.groups)
	}
	sc := SegmentCounts{Totals: true}
	for m, n := range b.totals {
		sc.Entries = append(sc.Entries, CountEntry{Minute: m, Level: -1, Count: n})
	}
	sortEntries(sc.Entries)
	return sc
}

// NewSegmentCounts builds a segment's counts from its groups, sorted by
// minute and level.
func NewSegmentCounts(groups []MinuteCount) SegmentCounts {
	idx := map[sql.NullString]int{}
	var levels []sql.NullString
	for _, g := range groups {
		if _, ok := idx[g.Level]; !ok {
			idx[g.Level] = len(levels)
			levels = append(levels, g.Level)
		}
	}
	var sc SegmentCounts
	if len(levels) > MaxCountLevels {
		var b CountsBuilder
		for _, g := range groups {
			b.Add(g)
		}
		return b.Counts()
	} else {
		sort.Slice(levels, func(i, j int) bool {
			if levels[i].Valid != levels[j].Valid {
				return !levels[i].Valid
			}
			return levels[i].String < levels[j].String
		})
		for i, l := range levels {
			idx[l] = i
		}
		sc.Levels = levels
		merged := map[[2]int64]int64{}
		for _, g := range groups {
			merged[[2]int64{g.Minute, int64(idx[g.Level])}] += g.Count
		}
		for k, n := range merged {
			sc.Entries = append(sc.Entries, CountEntry{Minute: k[0], Level: int(k[1]), Count: n})
		}
	}
	sortEntries(sc.Entries)
	return sc
}

// Total is the number of events the counts hold.
func (sc SegmentCounts) Total() int64 {
	var n int64
	for _, e := range sc.Entries {
		n += e.Count
	}
	return n
}

// ValidFor reports whether the counts describe s's file as its row
// stands: s is sealed, archived or rehydrated with a local file, and
// its hash and row count are the ones the counts were stored with and
// add up to.
func (sc SegmentCounts) ValidFor(s Segment) bool {
	switch s.State {
	case StateSealed, StateArchived, StateRehydrated:
	default:
		return false
	}
	return s.LocalPath.Valid && s.LocalPath.String != "" &&
		s.ParquetSHA256.Valid && sc.SHA != "" && strings.EqualFold(sc.SHA, s.ParquetSHA256.String) &&
		sc.Rows == s.RowCount && sc.Total() == sc.Rows
}

const (
	countsVersion     = 1
	countsFlagTotals  = 1
	countsMaxDecoding = 1 << 24
)

// Encode writes the counts' binary form: a version byte, a flags byte,
// the level values, then each entry as the minute's difference from the
// previous one (signed), its level index (unless totals only) and its
// count.
func (sc SegmentCounts) Encode() []byte {
	b := []byte{countsVersion, 0}
	if sc.Totals {
		b[1] |= countsFlagTotals
	}
	b = binary.AppendUvarint(b, uint64(len(sc.Levels)))
	for _, l := range sc.Levels {
		if !l.Valid {
			b = append(b, 0)
			continue
		}
		b = append(b, 1)
		b = binary.AppendUvarint(b, uint64(len(l.String)))
		b = append(b, l.String...)
	}
	b = binary.AppendUvarint(b, uint64(len(sc.Entries)))
	var prev int64
	for _, e := range sc.Entries {
		b = binary.AppendVarint(b, e.Minute-prev)
		prev = e.Minute
		if !sc.Totals {
			b = binary.AppendUvarint(b, uint64(e.Level))
		}
		b = binary.AppendUvarint(b, uint64(e.Count))
	}
	return b
}

var errCountsCorrupt = errors.New("segment counts: corrupt encoding")

// DecodeSegmentCounts reads Encode's form; SHA and Rows are left zero.
func DecodeSegmentCounts(b []byte) (SegmentCounts, error) {
	var sc SegmentCounts
	if len(b) < 2 || b[0] != countsVersion {
		return sc, errCountsCorrupt
	}
	sc.Totals = b[1]&countsFlagTotals != 0
	p := b[2:]
	uv := func() (uint64, bool) {
		v, n := binary.Uvarint(p)
		if n <= 0 {
			return 0, false
		}
		p = p[n:]
		return v, true
	}
	nl, ok := uv()
	if !ok || nl > MaxCountLevels {
		return sc, errCountsCorrupt
	}
	for i := uint64(0); i < nl; i++ {
		if len(p) < 1 {
			return sc, errCountsCorrupt
		}
		valid := p[0] == 1
		p = p[1:]
		if !valid {
			sc.Levels = append(sc.Levels, sql.NullString{})
			continue
		}
		n, ok := uv()
		if !ok || n > uint64(len(p)) {
			return sc, errCountsCorrupt
		}
		sc.Levels = append(sc.Levels, sql.NullString{String: string(p[:n]), Valid: true})
		p = p[n:]
	}
	ne, ok := uv()
	// Every entry takes at least two bytes (its minute and its count),
	// so a blob claiming more is corrupt; checked before allocating.
	if !ok || ne > countsMaxDecoding || ne > uint64(len(p))/2 {
		return sc, errCountsCorrupt
	}
	sc.Entries = make([]CountEntry, 0, ne)
	var prev int64
	for i := uint64(0); i < ne; i++ {
		d, n := binary.Varint(p)
		if n <= 0 {
			return sc, errCountsCorrupt
		}
		p = p[n:]
		e := CountEntry{Minute: prev + d, Level: -1}
		prev = e.Minute
		if !sc.Totals {
			l, ok := uv()
			if !ok || l >= uint64(len(sc.Levels)) {
				return sc, errCountsCorrupt
			}
			e.Level = int(l)
		}
		c, ok := uv()
		if !ok {
			return sc, errCountsCorrupt
		}
		e.Count = int64(c)
		sc.Entries = append(sc.Entries, e)
	}
	if len(p) != 0 {
		return sc, errCountsCorrupt
	}
	return sc, nil
}

// SegmentCountsFor returns the stored counts of the given segments, by
// segment id. Segments with none, or whose row does not decode, are
// left out.
func (c *Catalog) SegmentCountsFor(ctx context.Context, ids []string) (map[string]SegmentCounts, error) {
	out := map[string]SegmentCounts{}
	const chunk = 500
	for len(ids) > 0 {
		part := ids[:min(chunk, len(ids))]
		ids = ids[len(part):]
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		rows, err := c.db.QueryContext(ctx, `SELECT segment_id, parquet_sha256, row_count, counts FROM segment_counts
        WHERE segment_id IN (?`+strings.Repeat(", ?", len(part)-1)+`)`, args...)
		if err != nil {
			return nil, fmt.Errorf("reading segment counts: %w", err)
		}
		for rows.Next() {
			var id, sha string
			var n int64
			var blob []byte
			if err := rows.Scan(&id, &sha, &n, &blob); err != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("reading segment counts: %w", err)
			}
			sc, err := DecodeSegmentCounts(blob)
			if err != nil {
				continue
			}
			sc.SHA, sc.Rows = sha, n
			out[id] = sc
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// StoreSegmentCounts stores counts a histogram took from segment id's
// file, but only while the segment's row still names that file (its
// hash and row count), is not lost and has a local file. It reports
// whether they were stored.
func (c *Catalog) StoreSegmentCounts(ctx context.Context, id string, sc SegmentCounts) (bool, error) {
	if sc.SHA == "" || sc.Total() != sc.Rows {
		return false, nil
	}
	res, err := c.db.ExecContext(ctx, `INSERT OR REPLACE INTO segment_counts(segment_id, parquet_sha256, row_count, counts, created_at)
        SELECT ?, ?, ?, ?, ? WHERE EXISTS (
            SELECT 1 FROM segments WHERE id = ? AND lower(parquet_sha256) = lower(?) AND row_count = ?
              AND state <> ? AND local_path IS NOT NULL AND local_path <> '')`,
		id, sc.SHA, sc.Rows, sc.Encode(), time.Now().UTC(), id, sc.SHA, sc.Rows, StateLost)
	if err != nil {
		return false, fmt.Errorf("storing counts of segment %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// PruneSegmentCounts removes counts that no longer describe their
// segment's file: the segment is lost, or its hash or row count has
// changed. A Logpond from before #130 leaves such rows behind; reads
// ignore them anyway. It returns the number removed.
func (c *Catalog) PruneSegmentCounts(ctx context.Context) (int64, error) {
	res, err := c.db.ExecContext(ctx, `DELETE FROM segment_counts WHERE segment_id IN (
        SELECT c.segment_id FROM segment_counts c JOIN segments s ON s.id = c.segment_id
        WHERE s.state = ? OR s.parquet_sha256 IS NULL
           OR lower(s.parquet_sha256) <> lower(c.parquet_sha256) OR s.row_count <> c.row_count)`, StateLost)
	if err != nil {
		return 0, fmt.Errorf("pruning segment counts: %w", err)
	}
	return res.RowsAffected()
}

// insertSealCounts writes counts for a segment being sealed, inside the
// seal's transaction.
func insertSealCounts(ctx context.Context, tx *sql.Tx, id string, u SealedSegmentUpdate) error {
	sc := *u.Counts
	_, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO segment_counts(segment_id, parquet_sha256, row_count, counts, created_at)
        VALUES (?, ?, ?, ?, ?)`, id, u.ParquetSHA256, u.RowCount, sc.Encode(), time.Now().UTC())
	return err
}

func sortEntries(es []CountEntry) {
	sort.Slice(es, func(i, j int) bool {
		a, b := es[i], es[j]
		if a.Minute != b.Minute {
			return a.Minute < b.Minute
		}
		return a.Level < b.Level
	})
}
