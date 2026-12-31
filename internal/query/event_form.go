package query

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/dokku/logpond/internal/ingest"
)

// Form is the columns a search's page rows are read with (#142). A
// sealed fetch decodes a whole vector of each body column it selects
// for every row group a page row lands in, so a page that shows only
// the start of message reads neither raw nor attributes.
type Form int

const (
	// FormFull reads every column whole: export, `logpond read` and the
	// event fetch.
	FormFull Form = iota
	// FormAPI reads every column, message and raw only to their first
	// characters, with their full lengths (POST /api/query).
	FormAPI
	// FormUI reads the core columns and the start of message, with its
	// full length: no attributes, no raw (the Search view's rows).
	FormUI
)

// CheckBytes is how many leading bytes of message a place id's check
// covers. It does not follow any display limit, so an event has one id
// whatever the limit; changing it changes every id and needs a new id
// version.
const CheckBytes = 1024

// fetchCols is how a page fetch reads its rows: the form and, for the
// cut forms, how many characters of message and raw it selects (0 for
// all of them).
type fetchCols struct {
	form   Form
	prefix int64
}

// fetchColsFor is the fetch req asks for. The cut forms select at
// least CheckBytes characters, so an id's check can be made from what
// they read; DuckDB's left() counts characters, which are at least as
// many bytes, so the display cut in bytes always has its bytes too.
func fetchColsFor(req Request) fetchCols {
	if req.Form == FormFull {
		return fetchCols{}
	}
	if req.DisplayLimit <= 0 {
		if req.Form == FormAPI {
			return fetchCols{}
		}
		return fetchCols{form: FormUI}
	}
	return fetchCols{form: req.Form, prefix: max(req.DisplayLimit, CheckBytes)}
}

type fetchColsKey struct{}

// withFetchCols carries a request's fetch to the statements that read
// its page rows (the sealed fetch, the full-row statement, the open
// fetch), whichever path picked them: keys first, the match cache or a
// fold with the facets.
func withFetchCols(ctx context.Context, fc fetchCols) context.Context {
	if fc == (fetchCols{}) {
		return ctx
	}
	return context.WithValue(ctx, fetchColsKey{}, fc)
}

func fetchColsOf(ctx context.Context) fetchCols {
	fc, _ := ctx.Value(fetchColsKey{}).(fetchCols)
	return fc
}

// list is the select list of a fetch on a segment with the given
// layout, before the row's position: the stored row's columns (see
// storedRow) with message and the line read to the form's prefix,
// their full lengths, and the sum a time id is made of, which an open
// segment's rows need when the line is not read whole.
func (fc fetchCols) list(open bool, layout Layout) string {
	v2 := layout.SchemaVersion() >= SchemaV2
	line, at, lineLen := colRaw, "NULL::INTEGER", "strlen(raw)"
	if v2 {
		// The casts do nothing on the INTEGER columns Logpond writes;
		// an imported file's can hold a value the reader has no room for.
		line, at, lineLen = colRest, atSQL, "coalesce(TRY_CAST(line_bytes AS BIGINT), strlen(rest))"
	}
	sum := "NULL::VARCHAR"
	// A row read whole has what its sum is made of (rawSumOf).
	if open && fc.form != FormFull {
		sum = layout.timeSumSQL()
	}
	left := func(col string) string {
		if fc.prefix <= 0 {
			return col
		}
		return "left(" + col + ", " + strconv.FormatInt(fc.prefix, 10) + ") AS " + col
	}
	switch fc.form {
	case FormAPI:
		return `"timestamp", service, level, ` + left("message") + `, host, source, ` + attributesColumn + `, ` + left(line) +
			`, ` + at + `, strlen(message), ` + lineLen + `, ` + sum
	case FormUI:
		return `"timestamp", service, level, ` + left("message") + `, host, source, NULL::VARCHAR AS attributes, NULL::VARCHAR AS ` + line +
			`, NULL::INTEGER, strlen(message), NULL::BIGINT, ` + sum
	}
	return `"timestamp", service, level, message, host, source, ` + attributesColumn + `, ` + line +
		`, ` + at + `, NULL::BIGINT, NULL::BIGINT, ` + sum
}

// reads is the body columns the select list decodes.
func (fc fetchCols) reads() readSet {
	if fc.form == FormUI {
		return readSet{colMessage: readSelect}
	}
	return fetchReads()
}

// attributesOnlyList is the select list of a statement that reads only
// an event's time and attributes (the CSV export's header pass).
const attributesOnlyList = `"timestamp", ` + attributesColumn

// storedRow is one stored row as a statement selected it, and the one
// place that turns it into an event (#143). The columns are those of
// fetchCols.list, or of attributesOnlyList when attrsOnly is set:
// version 1 and version 2 files select the same list, a version 1
// file's raw standing in for rest with no message offset, so every
// reader of stored rows goes through here.
type storedRow struct {
	fc        fetchCols
	attrsOnly bool

	ev                       ResultEvent
	source, attrs, line, sum sql.NullString
	at, mlen, llen           sql.NullInt64
}

// dest is the scan destinations for the row's columns, followed by
// extra (the row's position, for the statements that select it).
func (r *storedRow) dest(extra ...any) []any {
	*r = storedRow{fc: r.fc, attrsOnly: r.attrsOnly}
	if r.attrsOnly {
		return append([]any{&r.ev.Timestamp, &r.attrs}, extra...)
	}
	return append([]any{&r.ev.Timestamp, &r.ev.Service, &r.ev.Level, &r.ev.Message, &r.ev.Host, &r.source,
		&r.attrs, &r.line, &r.at, &r.mlen, &r.llen, &r.sum}, extra...)
}

// event is the scanned row as an event of segmentID, in the fetch's
// form. Full rebuilds the line from message and rest. API has the
// line's first characters, rebuilt from the first characters of each
// part, and both full lengths. UI has message alone.
func (r *storedRow) event(segmentID string) ResultEvent {
	ev := r.ev
	ev.SegmentID = segmentID
	ev.Timestamp = ev.Timestamp.UTC()
	if r.attrsOnly || r.fc.form != FormUI {
		ev.Attributes = "{}"
		if r.attrs.Valid {
			ev.Attributes = r.attrs.String
		}
	}
	if r.attrsOnly {
		return ev
	}
	// A file Logpond did not write can hold a NULL source.
	ev.Source = r.source.String
	ev.MessageBytes = int64(len(ev.Message.String))
	if r.mlen.Valid {
		ev.MessageBytes = r.mlen.Int64
	}
	ev.Raw = r.line.String
	// A split row: the line is rest with the message put back. A
	// negative offset, which only a file Logpond did not write can
	// hold, is a whole-line row here as in timeSumSQL.
	split := r.at.Valid && r.at.Int64 >= 0 && r.line.Valid
	switch {
	case split && r.fc.form == FormFull:
		ev.Raw = ingest.RebuildLine(ev.Message.String, r.line.String, int(r.at.Int64))
	case split:
		whole := ev.MessageBytes == int64(len(ev.Message.String))
		ev.Raw = ingest.RebuildLinePrefix(ev.Message.String, whole, r.line.String, int(r.at.Int64))
	}
	if r.fc.form != FormUI {
		ev.RawBytes = int64(len(ev.Raw))
		if r.llen.Valid {
			// No less than what was read: a file Logpond did not
			// write may give a length that is not its line's (#394).
			ev.RawBytes = max(r.llen.Int64, ev.RawBytes)
		}
	}
	if r.sum.Valid {
		if b, err := hex.DecodeString(r.sum.String); err == nil && len(b) >= rawSumBytes {
			copy(ev.mint.rawSum[:], b)
			ev.mint.hasSum = true
		}
	}
	// A row read whole: its sum can be taken from its line (rawSumOf).
	ev.mint.rawWhole = r.fc.form == FormFull
	ev.mint.splitAt = -1
	if split {
		ev.mint.splitAt = int(r.at.Int64)
	}
	return ev
}

// scanStored reads the rows of a statement whose select list is a
// storedRow's (fc.list, or attributesOnlyList when attrsOnly), then the
// row's position, and hands each to fn.
func scanStored(rows *sql.Rows, segmentID string, fc fetchCols, attrsOnly bool, fn func(ResultEvent, int64) error) error {
	row := storedRow{fc: fc, attrsOnly: attrsOnly}
	for rows.Next() {
		var pos int64
		if err := rows.Scan(row.dest(&pos)...); err != nil {
			return fmt.Errorf("segment %s: scan: %w", segmentID, err)
		}
		if err := fn(row.event(segmentID), pos); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("segment %s: %w", segmentID, err)
	}
	return nil
}

// scanFetched is scanStored for a page fetch's rows.
func scanFetched(rows *sql.Rows, segmentID string, fc fetchCols, fn func(ResultEvent, int64) error) error {
	return scanStored(rows, segmentID, fc, false, fn)
}

// StoredRowSelect is the select list that reads whole events from a
// Parquet file with the given layout: every column whole, or only the
// time and attributes when attrsOnly is set. timestamp is the
// expression for the event's time. ScanStoredRow reads its rows.
func StoredRowSelect(layout Layout, attrsOnly bool, timestamp string) string {
	list := attributesOnlyList
	if !attrsOnly {
		list = fetchCols{}.list(false, layout)
	}
	return timestamp + strings.TrimPrefix(list, `"timestamp"`)
}

// ScanStoredRow reads the current row of a statement whose select list
// is StoredRowSelect's followed by the columns extra receives, and
// returns its event. The event has no segment id.
func ScanStoredRow(rows *sql.Rows, attrsOnly bool, extra ...any) (ResultEvent, error) {
	row := storedRow{attrsOnly: attrsOnly}
	if err := rows.Scan(row.dest(extra...)...); err != nil {
		return ResultEvent{}, err
	}
	return row.event(""), nil
}

// mintInfo is what an event's id is made of beyond its columns: the
// sealed file it was read from, and the first bytes of md5(raw).
type mintInfo struct {
	fileID  [fileIDBytes]byte
	hasFile bool
	rawSum  [rawSumBytes]byte
	hasSum  bool
	// rawWhole: Raw holds the whole line, so the sum can be taken in Go
	// when an id needs it. splitAt is then the row's message offset, or
	// below 0 for a whole-line row; the zero mintInfo has rawWhole false.
	rawWhole bool
	splitAt  int
}

func (m *mintInfo) setRawSum(raw string) {
	s := md5.Sum([]byte(raw))
	copy(m.rawSum[:], s[:])
	m.hasSum = true
}

// Cut is the full byte length of each body a display limit cut; 0 for
// one it did not cut (#142).
type Cut struct {
	Message int64
	Raw     int64
}

// Any reports whether anything was cut.
func (c Cut) Any() bool { return c.Message > 0 || c.Raw > 0 }

// finishPage gives each of a page's events its id and cuts its message
// and raw to limit bytes (0 keeps them whole). The id is made first,
// from what the fetch read, so it does not depend on the limit.
func finishPage(evs []ResultEvent, limit int64) {
	for i := range evs {
		ev := &evs[i]
		ev.ID = mintEventID(*ev)
		if limit <= 0 {
			continue
		}
		if ev.Message.Valid && ev.MessageBytes > limit {
			ev.Message.String = CutText(ev.Message.String, limit)
			ev.Cut.Message = ev.MessageBytes
		}
		if ev.RawBytes > limit {
			ev.Raw = CutText(ev.Raw, limit)
			ev.Cut.Raw = ev.RawBytes
		}
	}
}
