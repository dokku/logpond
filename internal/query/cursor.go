package query

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// cursorVersion is the version of the cursors Run hands out. Cursors
// without a version were handed out before #232 and hold only the last
// event's timestamp and segment.
const cursorVersion = 2

// cursorState is the structure encoded into the opaque cursor token: the
// page's last event's place in the total order Run reads in (#232). That
// order is the sort key, then the segment id, then the event's position
// in its segment (rowPos), ties in the direction of the sort key.
type cursorState struct {
	Version   int       `json:"v,omitempty"`
	Timestamp time.Time `json:"ts"`
	SegmentID string    `json:"seg"`
	// Order is the sort direction the cursor was handed out for, "a" or
	// "d".
	Order string `json:"o,omitempty"`
	// Kind, File and Row are the event's rowPos: Kind "a" for an open
	// segment, with the file and rowid, or "p" for a Parquet, with the
	// file_row_number.
	Kind string `json:"k,omitempty"`
	File *int64 `json:"f,omitempty"`
	Row  *int64 `json:"r,omitempty"`

	// onTime is set when the request sorts on timestamp, the only sort
	// a cursor moves (other sorts are #245).
	onTime bool
}

// cursorAfter is the cursor that resumes after ev, the last event of a
// page sorted by keys. ok is false for an event with no position, which
// no segment Run reads gives: a cursor without one would resume at the
// same place, so none is handed out.
func cursorAfter(ev ResultEvent, keys []SortKey) (cursorState, bool) {
	c := cursorState{Version: cursorVersion, Timestamp: ev.Timestamp, SegmentID: ev.SegmentID, Order: "a"}
	if strings.EqualFold(keys[0].Order, "desc") {
		c.Order = "d"
	}
	num := ev.row.num
	switch ev.row.kind {
	case rowOpen:
		file := ev.row.file
		c.Kind, c.File, c.Row = string(rune(rowOpen)), &file, &num
	case rowParquet:
		c.Kind, c.Row = string(rune(rowParquet)), &num
	default:
		return cursorState{}, false
	}
	return c, true
}

func encodeCursor(c cursorState) string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

// decodeCursor reads a cursor token. A token that does not decode, or a
// versioned one with a field missing or unknown, is invalidated.
func decodeCursor(s string) (*cursorState, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, ErrCursorInvalidated
	}
	var c cursorState
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, ErrCursorInvalidated
	}
	c.Timestamp = c.Timestamp.UTC()
	switch c.Version {
	case 0:
		return &c, nil
	case cursorVersion:
	default:
		return nil, ErrCursorInvalidated
	}
	if c.Timestamp.IsZero() || c.SegmentID == "" || (c.Order != "a" && c.Order != "d") || c.Row == nil {
		return nil, ErrCursorInvalidated
	}
	switch c.Kind {
	case string(rune(rowOpen)):
		if c.File == nil || (*c.File != 0 && *c.File != 1) {
			return nil, ErrCursorInvalidated
		}
	case string(rune(rowParquet)):
		if c.File != nil {
			return nil, ErrCursorInvalidated
		}
	default:
		return nil, ErrCursorInvalidated
	}
	return &c, nil
}

// compileCursor decodes the cursor token for a request sorted by keys.
// An empty token gives a nil state. A cursor with more than one sort key
// is refused with ErrInvalidSort: it holds the timestamp only, so it
// cannot resume inside a tie on the other keys (#245). A cursor handed
// out for the other sort direction is invalidated.
func compileCursor(token string, keys []SortKey) (*cursorState, error) {
	if token == "" {
		return nil, nil
	}
	if len(keys) > 1 {
		return nil, fmt.Errorf("%w: a cursor needs a single sort key", ErrInvalidSort)
	}
	c, err := decodeCursor(token)
	if err != nil {
		return nil, err
	}
	desc := strings.EqualFold(keys[0].Order, "desc")
	if c.Version != 0 && (c.Order == "d") != desc {
		return nil, ErrCursorInvalidated
	}
	c.onTime = keys[0].Field == "timestamp"
	return c, nil
}

// clause is the WHERE fragment that keeps the rows of segment segID,
// whose rows have positions of kind, that come after the cursor in the
// order Run reads in. desc is the sort direction. A nil cursor, or one
// on a sort other than timestamp, gives no fragment.
//
// For desc, with the cursor at timestamp c in segment S:
//
//   - a segment whose id is above S comes before S at equal timestamps,
//     so only its rows before c are left: "timestamp" < c;
//   - one whose id is below S comes after S: "timestamp" <= c;
//   - in S, the rows before c and the rows at c past the cursor's
//     position: "timestamp" <= c AND ("timestamp" < c OR position < K).
//
// asc mirrors it. The bound on timestamp is kept outside the OR so the
// Parquet scan can filter on it.
//
// When the cursor's position does not apply to S, because S sealed
// since the cursor was handed out or the cursor is from before #232, S
// keeps all its rows at c; a cursor from before #232 keeps every
// segment's. The rows at c already shown can then come back once, and
// none is skipped.
func (c *cursorState) clause(segID string, kind byte, desc bool) Compiled {
	if c == nil || !c.onTime {
		return Compiled{}
	}
	strict, incl := ">", ">="
	if desc {
		strict, incl = "<", "<="
	}
	ts := `"timestamp" `
	inclusive := Compiled{SQL: ts + incl + " ?", Args: []any{c.Timestamp}}
	if c.Version == 0 {
		return inclusive
	}
	if segID != c.SegmentID {
		passed := segID < c.SegmentID
		if desc {
			passed = segID > c.SegmentID
		}
		if passed {
			return Compiled{SQL: ts + strict + " ?", Args: []any{c.Timestamp}}
		}
		return inclusive
	}
	if c.Kind != string(rune(kind)) {
		return inclusive
	}
	var pos string
	var args []any
	if kind == rowOpen {
		file, row := quoteIdent(duckdb.KeyFileColumn), quoteIdent(duckdb.KeyRowColumn)
		pos = fmt.Sprintf("%s %s ? OR (%s = ? AND %s %s ?)", file, strict, file, row, strict)
		args = []any{*c.File, *c.File, *c.Row}
	} else {
		pos = "file_row_number " + strict + " ?"
		args = []any{*c.Row}
	}
	return Compiled{
		SQL:  ts + incl + " ? AND (" + ts + strict + " ? OR " + pos + ")",
		Args: append([]any{c.Timestamp, c.Timestamp}, args...),
	}
}
