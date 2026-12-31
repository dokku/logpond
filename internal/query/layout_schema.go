package query

import (
	"crypto/md5"
	"encoding/hex"
	"strconv"
	"strings"
)

// Row schema versions (PRD §7.2, #143). A version 1 file stores an
// event's line in raw. A version 2 file stores it as message and rest:
// rest is the line with the message's value cut out, and message_at is
// the byte offset in rest where the message's canonical encoding goes
// back (NULL for a whole-line row, whose rest is the line).
const (
	SchemaV1 = 1
	SchemaV2 = 2
)

// layoutSchemaKey is the Layout entry that holds a file's row schema
// version when it is not 1. No column has this name: every other entry
// is a promoted column, whose name starts with AttributePrefix.
const layoutSchemaKey = "logpond.schema_version"

// layoutSplitFromKey is the Layout entry that holds the smallest
// message_at of a version 2 file's split rows, when the file's footer
// proves it (footer.splitFrom); see Layout.splitFrom. Only a sealed
// file's footer sets it.
const layoutSplitFromKey = "logpond.message_at_min"

// layoutLineLimitKey is the Layout entry that holds the longest line a
// split row of a version 2 file can have (footer.lineLimit), which a
// statement with conditions on raw holds the file to (maskSource). Only
// a sealed file's footer sets it.
const layoutLineLimitKey = "logpond.line_bytes_max"

// layoutOwnKey is the Layout entry of a version 2 file or open segment
// whose rows Logpond wrote itself and has had since: their line_bytes
// is the line's length. An imported or rehydrated file's is whatever
// its writer put there, and a filter on raw does not go by it
// (Layout.ownLengths).
const layoutOwnKey = "logpond.own_rows"

// layoutWholeKey is the Layout entry of a version 2 file from elsewhere
// whose footer says that no row has a message_at of 0 or more, so that
// every row's line is its rest (Layout.wholeClaimed). The footer's
// writer can have it wrong, so a statement that goes by it has the function check each
// row (maskSource), and nothing else reads the entry: a file Logpond
// sealed itself has layoutSplitFromKey for the same.
const layoutWholeKey = "logpond.whole_lines_claimed"

// Version 2's line columns.
const (
	colRest      = "rest"
	colMessageAt = "message_at"
	colLineBytes = "line_bytes"
)

// LayoutOf is the Layout of a Parquet file with the given columns
// (name to DuckDB type): its promoted columns and its row schema
// version, which the columns tell (a version 2 file has rest and no
// raw).
func LayoutOf(columns map[string]string) Layout {
	l := Layout{}
	raw, rest := false, false
	for name, typ := range columns {
		switch asciiLower(name) {
		case colRaw:
			raw = true
		case colRest:
			rest = true
		}
		if len(name) > len(AttributePrefix) && name[:len(AttributePrefix)] == AttributePrefix {
			l[name] = typ
		}
	}
	if rest && !raw {
		l[layoutSchemaKey] = strconv.Itoa(SchemaV2)
	}
	return l
}

// openLayout is the layout of an open segment: no promoted columns,
// and version 2 rows. A file from before #143 is read through a
// projection that gives it the same columns (duckdb.SchemaSQL), so
// every open segment has this layout.
var openLayout = Layout{layoutSchemaKey: strconv.Itoa(SchemaV2), layoutOwnKey: "1"}

// SchemaVersion is the row schema version of the segment the layout
// describes. A layout that names none is version 1.
func (l Layout) SchemaVersion() int {
	if l[layoutSchemaKey] == strconv.Itoa(SchemaV2) {
		return SchemaV2
	}
	return SchemaV1
}

// splitFrom is the offset every split row of the file starts its
// message at or after, when that is known: no row of the file has a
// message_at below it, and a row with none stores its line whole. A
// file known to hold whole lines only gives the largest offset.
func (l Layout) splitFrom() (int64, bool) {
	s, ok := l[layoutSplitFromKey]
	if !ok || l.SchemaVersion() < SchemaV2 {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// ownLengths reports whether a row's line_bytes can be taken for its
// line's length: Logpond wrote the rows.
func (l Layout) ownLengths() bool { return l[layoutOwnKey] != "" }

// wholeClaimed reports whether the footer of a file from elsewhere says
// that it holds whole lines only, which is not known until its rows
// are read.
func (l Layout) wholeClaimed() bool {
	return l[layoutWholeKey] != "" && l.SchemaVersion() >= SchemaV2
}

// withoutWhole is a copy of l that no longer says so.
func (l Layout) withoutWhole() Layout {
	out := Layout{}
	for k, t := range l {
		if k != layoutWholeKey {
			out[k] = t
		}
	}
	return out
}

// lineLimit is the longest line a split row of the file can have, 0
// when nothing says: an open segment, or a file read outside the pool.
func (l Layout) lineLimit() int64 {
	n, _ := strconv.ParseInt(l[layoutLineLimitKey], 10, 64)
	return max(n, 0)
}

// WithSchema returns a copy of l that names row schema version v.
func (l Layout) WithSchema(v int) Layout {
	out := Layout{}
	for k, t := range l {
		out[k] = t
	}
	delete(out, layoutSchemaKey)
	if v >= SchemaV2 {
		out[layoutSchemaKey] = strconv.Itoa(SchemaV2)
	}
	return out
}

// Promoted calls fn for each promoted column of the layout.
func (l Layout) Promoted(fn func(name, sqlType string)) {
	for name, typ := range l {
		if strings.HasPrefix(name, AttributePrefix) {
			fn(name, typ)
		}
	}
}

// lineColumn is the column free text and a filter on raw read beside
// message: raw, or rest on a version 2 segment.
func (l Layout) lineColumn() string {
	if l.SchemaVersion() >= SchemaV2 {
		return colRest
	}
	return colRaw
}

// wholeLineSQL is true for a version 2 row that stores its line whole.
const wholeLineSQL = "(" + atSQL + " IS NULL OR " + atSQL + " < 0)"

// atSQL is a row's message_at as the reader takes it. Logpond writes an
// INTEGER, on which the cast does nothing; an imported file's column can
// be any integer type (#411), and a value no line can have is read as
// none, a whole-line row.
const atSQL = "TRY_CAST(message_at AS INTEGER)"

// wholeAtSQL is true for a row of a file read as whole lines only whose
// message_at is as the footer says: NULL or below 0, before any cast.
const wholeAtSQL = "(message_at IS NULL OR message_at < 0)"

// lineBytesSQL is a row's line_bytes as a filter takes it: a value no
// line can have, which only an imported file holds, is read as none.
const lineBytesSQL = "CAST(TRY_CAST(line_bytes AS INTEGER) AS BIGINT)"

// timeSumSQL is the SQL for the sum a time id carries (PRD §13.32), as
// hex text. A version 1 row's is md5(raw). A version 2 whole-line
// row's is md5(rest), the same bytes; a split row's is the md5 of the
// two parts' sums and the offset, so SQL computes it without
// rebuilding the line. A negative offset is a whole-line row, as in
// TimeSum.
func (l Layout) timeSumSQL() string {
	if l.SchemaVersion() < SchemaV2 {
		return "md5(coalesce(raw, ''))"
	}
	return "CASE WHEN message_at IS NULL OR message_at < 0 THEN md5(coalesce(rest, ''))" +
		" ELSE md5(md5(coalesce(rest, '')) || md5(coalesce(message, '')) || CAST(message_at AS VARCHAR)) END"
}

// TimeSum is the sum a time id carries for an event stored as message
// and rest with the message at byte offset at; a negative at is a
// whole-line event, whose rest is its line. It is what timeSumSQL
// computes on the stored row.
func TimeSum(message, rest string, at int) [rawSumBytes]byte {
	var out [rawSumBytes]byte
	sum := md5.Sum([]byte(rest))
	if at >= 0 {
		m := md5.Sum([]byte(message))
		sum = md5.Sum([]byte(hex.EncodeToString(sum[:]) + hex.EncodeToString(m[:]) + strconv.Itoa(at)))
	}
	copy(out[:], sum[:])
	return out
}
