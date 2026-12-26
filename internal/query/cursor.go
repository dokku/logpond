package query

import (
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// cursorVersion is the version of the cursors Run hands out. Version 2
// cursors (#232) hold the timestamp of a page sorted on timestamp alone;
// cursors without a version were handed out before #232 and hold only
// the last event's timestamp and segment. Both are still read.
const cursorVersion = 3

// cursorWire is a cursor token's JSON, in every version.
type cursorWire struct {
	Version int `json:"v,omitempty"`
	// Timestamp and Order are version 0 and 2's sort value and
	// direction.
	Timestamp *time.Time `json:"ts,omitempty"`
	SegmentID string     `json:"seg"`
	Order     string     `json:"o,omitempty"`
	// Sort and Values are version 3's sort, "field:a" or "field:d" for
	// each key, and the event's value for each, a JSON null for NULL.
	Sort   []string  `json:"s,omitempty"`
	Values []*string `json:"x,omitempty"`
	// Kind, File and Row are the event's rowPos: Kind "a" for an open
	// segment, with the file and rowid, or "p" for a Parquet, with the
	// file_row_number.
	Kind string `json:"k,omitempty"`
	File *int64 `json:"f,omitempty"`
	Row  *int64 `json:"r,omitempty"`
}

// cursorState is a place in the total order Run reads in (#232, #245):
// the sort keys, then the segment id, then the event's position in its
// segment (rowPos), ties in the direction of the first key. A cursor is
// the place of a page's last event; Run also uses one for the page's
// current last event, to bound later segments' reads.
type cursorState struct {
	// legacy is a cursor from before #232: its keys are the request's,
	// and it has no position.
	legacy bool
	keys   []SortKey
	// vals holds the event's value for each key: a time.Time for
	// timestamp, a string, or nil for NULL.
	vals []any
	seg  string
	kind byte
	file int64
	row  int64
}

// placeOf is ev's place in the order keys give. ok is false for an event
// with no position, which no segment Run reads gives: a cursor without
// one would resume at the same place, so none is handed out.
func placeOf(ev ResultEvent, keys []SortKey) (cursorState, bool) {
	if ev.row.kind != rowOpen && ev.row.kind != rowParquet {
		return cursorState{}, false
	}
	c := cursorState{keys: keys, seg: ev.SegmentID, kind: ev.row.kind, file: ev.row.file, row: ev.row.num}
	for _, k := range keys {
		c.vals = append(c.vals, fieldValue(ev, k.Field))
	}
	return c, true
}

// fieldValue is ev's value of a sortable field, nil for NULL.
func fieldValue(ev ResultEvent, field string) any {
	null := func(s sql.NullString) any {
		if !s.Valid {
			return nil
		}
		return s.String
	}
	switch field {
	case "timestamp":
		return ev.Timestamp
	case "service":
		return null(ev.Service)
	case "level":
		return null(ev.Level)
	case "host":
		return null(ev.Host)
	case "source":
		return ev.Source
	}
	return nil
}

func encodeCursor(c cursorState) string {
	w := cursorWire{Version: cursorVersion, SegmentID: c.seg, Kind: string(rune(c.kind)), Row: &c.row}
	if c.kind == rowOpen {
		w.File = &c.file
	}
	for i, k := range c.keys {
		dir := "a"
		if k.Order == "desc" {
			dir = "d"
		}
		w.Sort = append(w.Sort, k.Field+":"+dir)
		var v *string
		switch x := c.vals[i].(type) {
		case time.Time:
			s := JSONTime(x).Format(time.RFC3339Nano)
			v = &s
		case string:
			v = &x
		}
		w.Values = append(w.Values, v)
	}
	b, _ := json.Marshal(w)
	return base64.RawURLEncoding.EncodeToString(b)
}

// decodeCursor reads a cursor token. A token that does not decode, or a
// versioned one with a field missing, unknown or malformed, is
// invalidated. A version 2 cursor reads as a version 3 one sorted on
// timestamp alone; one from before #232 has no keys or position.
func decodeCursor(s string) (*cursorState, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, ErrCursorInvalidated
	}
	var w cursorWire
	if err := json.Unmarshal(b, &w); err != nil {
		return nil, ErrCursorInvalidated
	}
	c := &cursorState{seg: w.SegmentID}
	switch w.Version {
	case 0:
		if w.Timestamp == nil || w.SegmentID == "" {
			return nil, ErrCursorInvalidated
		}
		c.legacy, c.vals = true, []any{w.Timestamp.UTC()}
		return c, nil
	case 2:
		if w.Timestamp == nil || w.Timestamp.IsZero() || (w.Order != "a" && w.Order != "d") || w.Sort != nil || w.Values != nil {
			return nil, ErrCursorInvalidated
		}
		order := "asc"
		if w.Order == "d" {
			order = "desc"
		}
		c.keys, c.vals = []SortKey{{Field: "timestamp", Order: order}}, []any{w.Timestamp.UTC()}
	case cursorVersion:
		if w.Timestamp != nil || w.Order != "" || len(w.Sort) == 0 || len(w.Sort) != len(w.Values) {
			return nil, ErrCursorInvalidated
		}
		for i, spec := range w.Sort {
			field, dir, _ := strings.Cut(spec, ":")
			if !SortableFields[field] || (dir != "a" && dir != "d") {
				return nil, ErrCursorInvalidated
			}
			order := "asc"
			if dir == "d" {
				order = "desc"
			}
			c.keys = append(c.keys, SortKey{Field: field, Order: order})
			v := w.Values[i]
			switch {
			case field == "timestamp":
				if v == nil {
					return nil, ErrCursorInvalidated
				}
				ts, err := time.Parse(time.RFC3339Nano, *v)
				if err != nil {
					return nil, ErrCursorInvalidated
				}
				c.vals = append(c.vals, ts.UTC())
			case v == nil && field == "source":
				// source is never NULL.
				return nil, ErrCursorInvalidated
			case v == nil:
				c.vals = append(c.vals, nil)
			default:
				c.vals = append(c.vals, *v)
			}
		}
	default:
		return nil, ErrCursorInvalidated
	}
	if w.SegmentID == "" || w.Row == nil {
		return nil, ErrCursorInvalidated
	}
	switch w.Kind {
	case string(rune(rowOpen)):
		if w.File == nil || (*w.File != 0 && *w.File != 1) {
			return nil, ErrCursorInvalidated
		}
		c.file = *w.File
	case string(rune(rowParquet)):
		if w.File != nil {
			return nil, ErrCursorInvalidated
		}
	default:
		return nil, ErrCursorInvalidated
	}
	c.kind, c.row = w.Kind[0], *w.Row
	return c, nil
}

// compileCursor decodes the cursor token for a request sorted by keys.
// An empty token gives a nil state. A cursor handed out for another
// sort, a key or a direction that differs, is invalidated; one from
// before #232 fits only a sort on timestamp alone.
func compileCursor(token string, keys []SortKey) (*cursorState, error) {
	if token == "" {
		return nil, nil
	}
	c, err := decodeCursor(token)
	if err != nil {
		return nil, err
	}
	if c.legacy {
		if len(keys) != 1 || keys[0].Field != "timestamp" {
			return nil, ErrCursorInvalidated
		}
		c.keys = keys
		return c, nil
	}
	if len(c.keys) != len(keys) {
		return nil, ErrCursorInvalidated
	}
	for i, k := range keys {
		if c.keys[i].Field != k.Field || !strings.EqualFold(c.keys[i].Order, k.Order) {
			return nil, ErrCursorInvalidated
		}
	}
	return c, nil
}

// cond is a WHERE fragment being built: an expression, or the constant
// true or false, which and and or fold away.
type cond struct {
	sql  string
	args []any
	// op is the expression's top-level operator, "" for one that needs
	// no parentheses, "AND" or "OR".
	op       string
	constant bool
	value    bool
	// rule is the expression's rule (#305); nil is unknown.
	rule *rule
}

var (
	condTrue  = cond{constant: true, value: true}
	condFalse = cond{constant: true, value: false}
)

func atom(sql string, args ...any) cond { return cond{sql: sql, args: args} }

// join joins a and b with op ("AND" or "OR"), parenthesising an operand
// whose own operator is the other one.
func join(op string, a, b cond) cond {
	if a.constant {
		if a.value == (op == "OR") {
			return a
		}
		return b
	}
	if b.constant {
		if b.value == (op == "OR") {
			return b
		}
		return a
	}
	wrap := func(c cond) string {
		if c.op != "" && c.op != op {
			return "(" + c.sql + ")"
		}
		return c.sql
	}
	r := ruleAndOf(a.rule, b.rule)
	if op == "OR" {
		r = ruleOrOf(a.rule, b.rule)
	}
	return cond{
		sql:  wrap(a) + " " + op + " " + wrap(b),
		args: append(append([]any(nil), a.args...), b.args...),
		op:   op,
		rule: r,
	}
}

func and(a, b cond) cond { return join("AND", a, b) }
func or(a, b cond) cond  { return join("OR", a, b) }

// keyConds is, for key k whose value at the place is v, the rows past
// the place on k (strict), at it (eq), and either (incl). NULL comes
// after every value in both directions. before reverses the order:
// the rows ahead of the place.
func keyConds(k SortKey, v any, before bool) (strict, eq, incl cond) {
	col := quoteIdent(k.Field)
	nullable := nullableField(k.Field)
	// past is whether the rows past the place on k are the greater
	// values.
	past := k.Order != "desc"
	if before {
		past = !past
	}
	op := "<"
	if past {
		op = ">"
	}
	isNull := atom(col + " IS NULL")
	if v == nil {
		if before {
			return atom(col + " IS NOT NULL"), isNull, condTrue
		}
		return condFalse, isNull, isNull
	}
	param, arg := textParam(v)
	strict = atom(col+" "+op+" "+param, arg)
	incl = atom(col+" "+op+"= "+param, arg)
	if t, ok := v.(time.Time); ok && k.Field == colTimestamp {
		strictOp, inclOp := OpLt, OpLte
		if past {
			strictOp, inclOp = OpGt, OpGte
		}
		strict.rule, incl.rule = timeBoundRule(strictOp, t), timeBoundRule(inclOp, t)
	}
	if nullable && !before {
		strict, incl = or(strict, isNull), or(incl, isNull)
	}
	return strict, atom(col+" = "+param, arg), incl
}

// clause is the WHERE fragment that keeps the rows of segment segID,
// whose rows have positions of kind, that come after the place in the
// order Run reads in. A nil place gives no fragment.
//
// For a single key on timestamp, desc, with the place at timestamp c in
// segment S:
//
//   - a segment whose id is above S comes before S at equal timestamps,
//     so only its rows before c are left: "timestamp" < c;
//   - one whose id is below S comes after S: "timestamp" <= c;
//   - in S, the rows before c and the rows at c past the place's
//     position: "timestamp" <= c AND ("timestamp" < c OR position < K).
//
// asc mirrors it. More keys extend the tie at c lexicographically
// (#245). The bound on the first key is kept outside the OR so the
// Parquet scan can filter on it.
//
// When the place's position does not apply to S, because S sealed since
// the cursor was handed out or the cursor is from before #232, S keeps
// all its rows tied with the place; a cursor from before #232 keeps
// every segment's. The rows tied with it already shown can then come
// back once, and none is skipped.
func (c *cursorState) clause(segID string, kind byte) Compiled {
	return c.build(segID, kind, false)
}

// beforeClause is the WHERE fragment that keeps the rows of segment
// segID that come before the place: Run's bound on later segments once
// it holds a page (#245).
func (c *cursorState) beforeClause(segID string, kind byte) Compiled {
	return c.build(segID, kind, true)
}

func (c *cursorState) build(segID string, kind byte, before bool) Compiled {
	if c == nil {
		return Compiled{}
	}
	rest := c.tie(segID, kind, before)
	for i := len(c.keys) - 1; i >= 0; i-- {
		strict, eq, incl := keyConds(c.keys[i], c.vals[i], before)
		switch {
		case rest.constant && rest.value:
			rest = incl
		case rest.constant:
			rest = strict
		case i == 0:
			rest = and(incl, or(strict, rest))
		default:
			rest = or(strict, and(eq, rest))
		}
	}
	if rest.constant {
		if rest.value {
			return Compiled{}
		}
		return Compiled{SQL: "FALSE", rule: falseRule}
	}
	return Compiled{SQL: rest.sql, Args: rest.args, rule: rest.rule}
}

// tie keeps the rows of segment segID tied with the place on every key
// that come after it (before: ahead of it): segments and then positions
// are in the direction of the first key.
func (c *cursorState) tie(segID string, kind byte, before bool) cond {
	desc := c.keys[0].Order == "desc"
	if before {
		desc = !desc
	}
	if c.legacy {
		return condTrue
	}
	if segID != c.seg {
		if (segID > c.seg) != desc {
			return condTrue
		}
		return condFalse
	}
	if c.kind != kind {
		return condTrue
	}
	strict := ">"
	if desc {
		strict = "<"
	}
	if kind == rowOpen {
		file, row := quoteIdent(duckdb.KeyFileColumn), quoteIdent(duckdb.KeyRowColumn)
		return cond{
			sql:  fmt.Sprintf("%s %s ? OR (%s = ? AND %s %s ?)", file, strict, file, row, strict),
			args: []any{c.file, c.file, c.row},
			op:   "OR",
		}
	}
	return atom("file_row_number "+strict+" ?", c.row)
}
