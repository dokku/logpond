package query

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
)

func rawCursor(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

// #232: the decode rules for cursors, and the clause each segment gets.
func TestCompileCursor_Rules(t *testing.T) {
	desc := []SortKey{{Field: "timestamp", Order: "desc"}}
	ts := `"ts":"2026-05-12T14:45:00Z","seg":"202605121400"`
	for _, tc := range []struct {
		name, token string
		keys        []SortKey
		want        error
	}{
		{"legacy", rawCursor(`{` + ts + `}`), desc, nil},
		{"open", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"a","f":1,"r":7}`), desc, nil},
		{"parquet", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"p","r":7}`), desc, nil},
		{"not base64", "!!", desc, ErrCursorInvalidated},
		{"not json", rawCursor(`nope`), desc, ErrCursorInvalidated},
		{"unknown version", rawCursor(`{"v":3,` + ts + `,"o":"d","k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"no kind", rawCursor(`{"v":2,` + ts + `,"o":"d","r":7}`), desc, ErrCursorInvalidated},
		{"unknown kind", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"z","r":7}`), desc, ErrCursorInvalidated},
		{"open without file", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"a","r":7}`), desc, ErrCursorInvalidated},
		{"open with a third file", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"a","f":2,"r":7}`), desc, ErrCursorInvalidated},
		{"parquet with a file", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"p","f":0,"r":7}`), desc, ErrCursorInvalidated},
		{"no row", rawCursor(`{"v":2,` + ts + `,"o":"d","k":"p"}`), desc, ErrCursorInvalidated},
		{"no order", rawCursor(`{"v":2,` + ts + `,"k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"no segment", rawCursor(`{"v":2,"ts":"2026-05-12T14:45:00Z","o":"d","k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"other direction", rawCursor(`{"v":2,` + ts + `,"o":"a","k":"p","r":7}`), desc, ErrCursorInvalidated},
		{"two sort keys", rawCursor(`{` + ts + `}`), append(desc, SortKey{Field: "level", Order: "asc"}), ErrInvalidSort},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := compileCursor(tc.token, tc.keys)
			if !errors.Is(err, tc.want) && !(tc.want == nil && err == nil) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCursorClause(t *testing.T) {
	at := time.Date(2026, 5, 12, 14, 45, 0, 0, time.UTC)
	keys := func(order string) []SortKey { return []SortKey{{Field: "timestamp", Order: order}} }
	open, ok1 := cursorAfter(ResultEvent{Timestamp: at, SegmentID: "202605121500", row: rowPos{kind: rowOpen, file: 1, num: 7}}, keys("desc"))
	parquet, ok2 := cursorAfter(ResultEvent{Timestamp: at, SegmentID: "202605121500", row: rowPos{kind: rowParquet, num: 7}}, keys("asc"))
	if _, ok := cursorAfter(ResultEvent{Timestamp: at, SegmentID: "202605121500"}, keys("desc")); !ok1 || !ok2 || ok {
		t.Fatalf("cursorAfter ok: open %v, parquet %v, no position %v", ok1, ok2, ok)
	}
	legacy := cursorState{Timestamp: at, SegmentID: "202605121500"}
	for _, c := range []*cursorState{&open, &parquet, &legacy} {
		c.onTime = true
	}
	for _, tc := range []struct {
		name string
		c    *cursorState
		seg  string
		kind byte
		desc bool
		sql  string
		args int
	}{
		{"desc, segment above", &open, "202605121600", rowOpen, true, `"timestamp" < ?`, 1},
		{"desc, segment below", &open, "202605121400", rowParquet, true, `"timestamp" <= ?`, 1},
		{"desc, its segment", &open, "202605121500", rowOpen, true, `"timestamp" <= ? AND ("timestamp" < ? OR "lp_file" < ? OR ("lp_file" = ? AND "lp_row" < ?))`, 5},
		{"desc, its segment sealed since", &open, "202605121500", rowParquet, true, `"timestamp" <= ?`, 1},
		{"asc, segment below", &parquet, "202605121400", rowParquet, false, `"timestamp" > ?`, 1},
		{"asc, segment above", &parquet, "202605121600", rowOpen, false, `"timestamp" >= ?`, 1},
		{"asc, its segment", &parquet, "202605121500", rowParquet, false, `"timestamp" >= ? AND ("timestamp" > ? OR file_row_number > ?)`, 3},
		{"legacy, any segment", &legacy, "202605121600", rowOpen, true, `"timestamp" <= ?`, 1},
		{"no cursor", nil, "202605121500", rowOpen, true, ``, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.c.clause(tc.seg, tc.kind, tc.desc)
			if strings.TrimSpace(got.SQL) != tc.sql || len(got.Args) != tc.args {
				t.Fatalf("got %q %v, want %q with %d args", got.SQL, got.Args, tc.sql, tc.args)
			}
		})
	}
	// The cursor round-trips.
	back, err := decodeCursor(encodeCursor(open))
	if err != nil || back.Kind != "a" || *back.File != 1 || *back.Row != 7 || back.Order != "d" || !back.Timestamp.Equal(at) {
		t.Fatalf("round trip: %+v, %v", back, err)
	}
}
