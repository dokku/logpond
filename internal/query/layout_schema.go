package query

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strconv"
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
var openLayout = Layout{layoutSchemaKey: strconv.Itoa(SchemaV2)}

// SchemaVersion is the row schema version of the segment the layout
// describes. A layout that names none is version 1.
func (l Layout) SchemaVersion() int {
	if l[layoutSchemaKey] == strconv.Itoa(SchemaV2) {
		return SchemaV2
	}
	return SchemaV1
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
		if name != layoutSchemaKey {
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

// lineSQL is the SQL for a row's line as it was sent, which a filter on
// raw compares (PRD §7.3.4): raw on a version 1 segment. On a version 2
// segment a whole-line row's line is rest, and a split row's is rebuilt
// as ingest.RebuildLine does: rest cut at the byte offset message_at
// (through BLOB, since the offset counts bytes) with the message put
// back in the canonical encoding.
func (l Layout) lineSQL() string {
	if l.SchemaVersion() < SchemaV2 {
		return colRaw
	}
	// An offset inside a character, which only an imported file can
	// have, leaves bytes that are no text; they are read escaped rather
	// than fail the statement.
	part := func(slice string) string { return blobText("encode(rest)[" + slice + "]") }
	return "CASE WHEN " + wholeLineSQL + " THEN rest ELSE " + part("1:"+atSQL) + " || '\"' || " +
		canonicalBodySQL + " || '\"' || " + part(atSQL+" + 1:") + " END"
}

// canonicalBodySQL is the message as the canonical encoding writes it
// between its quotes (ingest.AppendCanonicalString): `\` and `"` take
// a backslash, the five short escapes their letters, and every other
// byte below 0x20 `\u00` and two lowercase hex digits. Those last are
// rare, so their 25 replaces run only for a message that holds one.
var canonicalBodySQL = func() string {
	short := "coalesce(message, '')"
	for _, e := range [][2]string{{`'\'`, `'\\'`}, {`'"'`, `'\"'`}, {"chr(8)", `'\b'`}, {"chr(12)", `'\f'`}, {"chr(10)", `'\n'`}, {"chr(13)", `'\r'`}, {"chr(9)", `'\t'`}} {
		short = "replace(" + short + ", " + e[0] + ", " + e[1] + ")"
	}
	all := short
	for b := 0; b < 0x20; b++ {
		switch b {
		case 8, 9, 10, 12, 13:
			continue
		}
		all = fmt.Sprintf(`replace(%s, chr(%d), '\u00%02x')`, all, b, b)
	}
	return `CASE WHEN regexp_matches(coalesce(message, ''), '[\x00-\x07\x0b\x0e-\x1f]') THEN ` + all + " ELSE " + short + " END"
}()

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
