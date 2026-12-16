package query

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strconv"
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

// list is the select list, before the row's position: timestamp,
// service, level, message, host, source, attributes, raw, message's
// and raw's full lengths, and, on an open segment, md5(raw), which a
// row's id is made of when raw is not read whole.
func (fc fetchCols) list(open bool) string {
	sum := "NULL::VARCHAR"
	if open && fc.form != FormFull {
		sum = "md5(coalesce(raw, ''))"
	}
	left := func(col string) string {
		if fc.prefix <= 0 {
			return col
		}
		return "left(" + col + ", " + strconv.FormatInt(fc.prefix, 10) + ") AS " + col
	}
	switch fc.form {
	case FormAPI:
		return `"timestamp", service, level, ` + left("message") + `, host, source, ` + attributesColumn + `, ` + left("raw") +
			`, strlen(message), strlen(raw), ` + sum
	case FormUI:
		return `"timestamp", service, level, ` + left("message") + `, host, source, NULL::VARCHAR AS attributes, NULL::VARCHAR AS raw` +
			`, strlen(message), NULL::BIGINT, ` + sum
	}
	return selectColumns + `, NULL::BIGINT, NULL::BIGINT, ` + sum
}

// reads is the body columns the select list decodes.
func (fc fetchCols) reads() readSet {
	if fc.form == FormUI {
		return readSet{colMessage: readSelect}
	}
	return fetchReads()
}

// scanFetched reads the rows of a statement whose select list is
// fc.list, then the row's position, and hands each to fn.
func scanFetched(rows *sql.Rows, segmentID string, fc fetchCols, fn func(ResultEvent, int64) error) error {
	for rows.Next() {
		var ev ResultEvent
		var attrs, raw, sum sql.NullString
		var mlen, rlen sql.NullInt64
		var pos int64
		if err := rows.Scan(&ev.Timestamp, &ev.Service, &ev.Level, &ev.Message, &ev.Host, &ev.Source,
			&attrs, &raw, &mlen, &rlen, &sum, &pos); err != nil {
			return fmt.Errorf("segment %s: scan: %w", segmentID, err)
		}
		if fc.form != FormUI {
			ev.Attributes = "{}"
			if attrs.Valid {
				ev.Attributes = attrs.String
			}
		}
		ev.Raw = raw.String
		ev.MessageBytes = int64(len(ev.Message.String))
		if mlen.Valid {
			ev.MessageBytes = mlen.Int64
		}
		if fc.form != FormUI {
			ev.RawBytes = int64(len(ev.Raw))
			if rlen.Valid {
				ev.RawBytes = rlen.Int64
			}
		}
		if sum.Valid {
			if b, err := hex.DecodeString(sum.String); err == nil && len(b) >= rawSumBytes {
				copy(ev.mint.rawSum[:], b)
				ev.mint.hasSum = true
			}
		}
		ev.mint.rawWhole = fc.form == FormFull
		ev.SegmentID = segmentID
		ev.Timestamp = ev.Timestamp.UTC()
		if err := fn(ev, pos); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("segment %s: %w", segmentID, err)
	}
	return nil
}

// mintInfo is what an event's id is made of beyond its columns: the
// sealed file it was read from, and the first bytes of md5(raw).
type mintInfo struct {
	fileID  [fileIDBytes]byte
	hasFile bool
	rawSum  [rawSumBytes]byte
	hasSum  bool
	// rawWhole: Raw holds the whole line, so md5(raw) can be taken in
	// Go when an id needs it.
	rawWhole bool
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
