package query

import (
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func rawCursor(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

// #232, #245: the decode rules for cursors.
func TestCompileCursor_Rules(t *testing.T) {
	desc := []SortKey{{Field: "timestamp", Order: "desc"}}
	two := []SortKey{{Field: "timestamp", Order: "desc"}, {Field: "level", Order: "asc"}}
	svc := []SortKey{{Field: "service", Order: "asc"}}
	ts := `"ts":"2026-05-12T14:45:00Z","seg":"202605121400"`
	pos := `"seg":"202605121400","k":"p","r":7`
	for _, tc := range []struct {
		name, token string
		keys        []SortKey
		want        error
	}{
		{"legacy", rawCursor(`{` + ts + `}`), desc, nil},
		{"legacy with two keys", rawCursor(`{` + ts + `}`), two, ErrCursorInvalidated},
		{"legacy on another field", rawCursor(`{` + ts + `}`), svc, ErrCursorInvalidated},
		{"v2 open", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"a","f":1,"r":7}`), desc, nil},
		{"v2 parquet", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"p","r":7}`), desc, nil},
		{"v2 with two keys", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"p","r":7}`), two, ErrCursorInvalidated},
		{"v2 other direction", rawCursor(`{"v":2,` + ts + `,"o":"a","k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"v2 no order", rawCursor(`{"v":2,` + ts + `,"k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"v2 no segment", rawCursor(`{"v":2,"ts":"2026-05-12T14:45:00Z","o":"d","k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"v3 two keys", rawCursor(`{"v":3,"s":["timestamp:d","level:a"],"x":["2026-05-12T14:45:00.123456Z","info"],` + pos + `}`), two, nil},
		{"v3 null value", rawCursor(`{"v":3,"s":["service:a"],"x":[null],` + pos + `}`), svc, nil},
		{"v3 other sort", rawCursor(`{"v":3,"s":["service:a"],"x":["api"],` + pos + `}`), desc, ErrCursorInvalidated},
		{"v3 other direction", rawCursor(`{"v":3,"s":["service:d"],"x":["api"],` + pos + `}`), svc, ErrCursorInvalidated},
		{"v3 fewer keys", rawCursor(`{"v":3,"s":["timestamp:d"],"x":["2026-05-12T14:45:00Z"],` + pos + `}`), two, ErrCursorInvalidated},
		{"v3 values short", rawCursor(`{"v":3,"s":["service:a","host:a"],"x":["api"],` + pos + `}`), svc, ErrCursorInvalidated},
		{"v3 no keys", rawCursor(`{"v":3,"s":[],"x":[],` + pos + `}`), svc, ErrCursorInvalidated},
		{"v3 unknown field", rawCursor(`{"v":3,"s":["message:a"],"x":["m"],` + pos + `}`), svc, ErrCursorInvalidated},
		{"v3 unknown order", rawCursor(`{"v":3,"s":["service:x"],"x":["api"],` + pos + `}`), svc, ErrCursorInvalidated},
		{"v3 null timestamp", rawCursor(`{"v":3,"s":["timestamp:d"],"x":[null],` + pos + `}`), desc, ErrCursorInvalidated},
		{"v3 bad timestamp", rawCursor(`{"v":3,"s":["timestamp:d"],"x":["yesterday"],` + pos + `}`), desc, ErrCursorInvalidated},
		{"v3 number value", rawCursor(`{"v":3,"s":["service:a"],"x":[7],` + pos + `}`), svc, ErrCursorInvalidated},
		{"v3 with ts", rawCursor(`{"v":3,"s":["service:a"],"x":["api"],"ts":"2026-05-12T14:45:00Z",` + pos + `}`), svc, ErrCursorInvalidated},
		{"not base64", "!!", desc, ErrCursorInvalidated},
		{"not json", rawCursor(`nope`), desc, ErrCursorInvalidated},
		{"unknown version", rawCursor(`{"v":4,` + ts + `,"o":"d","k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"no kind", rawCursor(`{"v":2,` + ts + `,"o":"d","r":7}`), desc, ErrCursorInvalidated},
		{"unknown kind", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"z","r":7}`), desc, ErrCursorInvalidated},
		{"open without file", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"a","r":7}`), desc, ErrCursorInvalidated},
		{"open with a third file", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"a","f":2,"r":7}`), desc, ErrCursorInvalidated},
		{"parquet with a file", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"p","f":0,"r":7}`), desc, ErrCursorInvalidated},
		{"no row", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"p"}`), desc, ErrCursorInvalidated},
		{"v3 no row", rawCursor(`{"v":3,"s":["service:a"],"x":["api"],"seg":"202605121400","k":"p"}`), svc, ErrCursorInvalidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := compileCursor(tc.token, tc.keys)
			if !errors.Is(err, tc.want) && !(tc.want == nil && err == nil) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

// #232: a single key on timestamp keeps its three forms.
func TestCursorClause(t *testing.T) {
	at := time.Date(2026, 5, 12, 14, 45, 0, 0, time.UTC)
	keys := func(order string) []SortKey { return []SortKey{{Field: "timestamp", Order: order}} }
	open, ok1 := placeOf(ResultEvent{Timestamp: at, SegmentID: "202605121500", row: rowPos{kind: rowOpen, file: 1, num: 7}}, keys("desc"))
	parquet, ok2 := placeOf(ResultEvent{Timestamp: at, SegmentID: "202605121500", row: rowPos{kind: rowParquet, num: 7}}, keys("asc"))
	if _, ok := placeOf(ResultEvent{Timestamp: at, SegmentID: "202605121500"}, keys("desc")); !ok1 || !ok2 || ok {
		t.Fatalf("placeOf ok: open %v, parquet %v, no position %v", ok1, ok2, ok)
	}
	legacy, err := compileCursor(rawCursor(`{"ts":"2026-05-12T14:45:00Z","seg":"202605121500"}`), keys("desc"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		c    *cursorState
		seg  string
		kind byte
		sql  string
		args int
	}{
		{"desc, segment above", &open, "202605121600", rowOpen, `"timestamp" < ?`, 1},
		{"desc, segment below", &open, "202605121400", rowParquet, `"timestamp" <= ?`, 1},
		{"desc, its segment", &open, "202605121500", rowOpen, `"timestamp" <= ? AND ("timestamp" < ? OR "lp_file" < ? OR ("lp_file" = ? AND "lp_row" < ?))`, 5},
		{"desc, its segment sealed since", &open, "202605121500", rowParquet, `"timestamp" <= ?`, 1},
		{"asc, segment below", &parquet, "202605121400", rowParquet, `"timestamp" > ?`, 1},
		{"asc, segment above", &parquet, "202605121600", rowOpen, `"timestamp" >= ?`, 1},
		{"asc, its segment", &parquet, "202605121500", rowParquet, `"timestamp" >= ? AND ("timestamp" > ? OR file_row_number > ?)`, 3},
		{"legacy, any segment", legacy, "202605121600", rowOpen, `"timestamp" <= ?`, 1},
		{"no cursor", nil, "202605121500", rowOpen, ``, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.c.clause(tc.seg, tc.kind)
			if strings.TrimSpace(got.SQL) != tc.sql || len(got.Args) != tc.args {
				t.Fatalf("got %q %v, want %q with %d args", got.SQL, got.Args, tc.sql, tc.args)
			}
		})
	}
	// The args are main's, in order (review S2).
	for _, tc := range []struct {
		c    *cursorState
		seg  string
		kind byte
		want []any
	}{
		{&open, "202605121600", rowOpen, []any{at}},
		{&open, "202605121400", rowParquet, []any{at}},
		{&open, "202605121500", rowOpen, []any{at, at, int64(1), int64(1), int64(7)}},
		{&parquet, "202605121500", rowParquet, []any{at, at, int64(7)}},
	} {
		if got := tc.c.clause(tc.seg, tc.kind).Args; fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%s: args %v, want %v", tc.seg, got, tc.want)
		}
	}
	// The cursor round-trips.
	back, err := decodeCursor(encodeCursor(open))
	if err != nil || back.kind != rowOpen || back.file != 1 || back.row != 7 || back.keys[0] != keys("desc")[0] || !back.vals[0].(time.Time).Equal(at) {
		t.Fatalf("round trip: %+v, %v", back, err)
	}
}

// #245: more keys, NULLs, and the bound ahead of a place.
func TestCursorClause_Keys(t *testing.T) {
	at := time.Date(2026, 5, 12, 14, 45, 0, 123456000, time.UTC)
	ev := ResultEvent{
		Timestamp: at, SegmentID: "202605121500", Level: sql.NullString{String: "info", Valid: true},
		row: rowPos{kind: rowParquet, num: 7},
	}
	place := func(keys ...SortKey) *cursorState {
		c, ok := placeOf(ev, keys)
		if !ok {
			t.Fatal("no place")
		}
		back, err := compileCursor(encodeCursor(c), keys)
		if err != nil {
			t.Fatal(err)
		}
		return back
	}
	tsDesc, lvlAsc := SortKey{Field: "timestamp", Order: "desc"}, SortKey{Field: "level", Order: "asc"}
	svcAsc, svcDesc := SortKey{Field: "service", Order: "asc"}, SortKey{Field: "service", Order: "desc"}
	lvlDesc := SortKey{Field: "level", Order: "desc"}
	for _, tc := range []struct {
		name   string
		c      *cursorState
		seg    string
		before bool
		sql    string
		args   int
	}{
		{"timestamp then level, its segment", place(tsDesc, lvlAsc), "202605121500", false,
			`"timestamp" <= ? AND ("timestamp" < ? OR "level" > ? OR "level" IS NULL OR ("level" = ? AND file_row_number < ?))`, 5},
		{"timestamp then level, a segment after", place(tsDesc, lvlAsc), "202605121400", false,
			`"timestamp" <= ? AND ("timestamp" < ? OR "level" >= ? OR "level" IS NULL)`, 3},
		{"timestamp then level, a segment before", place(tsDesc, lvlAsc), "202605121600", false,
			`"timestamp" <= ? AND ("timestamp" < ? OR "level" > ? OR "level" IS NULL)`, 3},
		{"level desc, a value", place(lvlDesc), "202605121400", false, `"level" <= ? OR "level" IS NULL`, 1},
		{"service asc, NULL, its segment", place(svcAsc), "202605121500", false, `"service" IS NULL AND file_row_number > ?`, 1},
		{"service asc, NULL, a segment before", place(svcAsc), "202605121400", false, `FALSE`, 0},
		{"service desc, NULL, a segment after", place(svcDesc), "202605121400", false, `"service" IS NULL`, 0},
		{"before: level desc, a value", place(lvlDesc), "202605121400", true, `"level" > ?`, 1},
		{"before: level desc, its segment", place(lvlDesc), "202605121500", true, `"level" >= ? AND ("level" > ? OR file_row_number > ?)`, 3},
		{"before: service asc, NULL, a segment after", place(svcAsc), "202605121600", true, `"service" IS NOT NULL`, 0},
		{"before: service asc, NULL, a segment before", place(svcAsc), "202605121400", true, ``, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.c.clause(tc.seg, rowParquet)
			if tc.before {
				got = tc.c.beforeClause(tc.seg, rowParquet)
			}
			if got.SQL != tc.sql || len(got.Args) != tc.args {
				t.Fatalf("got %q %v, want %q with %d args", got.SQL, got.Args, tc.sql, tc.args)
			}
		})
	}
}

// #245: NULL comes after every value in both directions, and is not "".
func TestCompareEvents_NullsLast(t *testing.T) {
	null := ResultEvent{SegmentID: "a"}
	empty := ResultEvent{SegmentID: "a", Service: sql.NullString{Valid: true}}
	api := ResultEvent{SegmentID: "a", Service: sql.NullString{String: "api", Valid: true}}
	for _, order := range []string{"asc", "desc"} {
		keys := []SortKey{{Field: "service", Order: order}}
		if compareEvents(null, api, keys) <= 0 || compareEvents(null, empty, keys) <= 0 || compareEvents(api, null, keys) >= 0 {
			t.Fatalf("%s: NULL not last", order)
		}
	}
	if compareEvents(empty, api, []SortKey{{Field: "service", Order: "asc"}}) >= 0 {
		t.Fatal(`"" not before "api" ascending`)
	}
}

// The cap's message writes its range as the config would (#245 review).
func TestFormatRange(t *testing.T) {
	for d, want := range map[time.Duration]string{
		24 * time.Hour:     "24h",
		36 * time.Hour:     "36h",
		48 * time.Hour:     "2d",
		7 * 24 * time.Hour: "7d",
		90 * time.Minute:   "1h30m",
		10 * time.Minute:   "10m",
		30 * time.Minute:   "30m",
	} {
		if got := formatRange(d); got != want {
			t.Errorf("%v: %q, want %q", d, got, want)
		}
	}
}
