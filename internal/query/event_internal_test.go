package query

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCutText(t *testing.T) {
	four := "😀" // 4 bytes
	cases := []struct {
		name  string
		in    string
		limit int64
		want  string
	}{
		{"under", "abc", 4, "abc"},
		{"at the limit", "abcd", 4, "abcd"},
		{"ascii", "abcdef", 4, "abcd"},
		{"off", "abcdef", 0, "abcdef"},
		{"rune across the edge", "ab" + four, 4, "ab"},
		{"rune ends at the edge", four + "x", 4, four},
		{"4-byte rune at a 4,096 edge", strings.Repeat("a", 4094) + four, 4096, strings.Repeat("a", 4094)},
		{"invalid bytes near the edge", "ab\x80\x80\x80\x80\x80", 5, "ab\x80\x80\x80"},
	}
	for _, c := range cases {
		got := CutText(c.in, c.limit)
		if got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
		if int64(len(got)) > c.limit && c.limit > 0 {
			t.Errorf("%s: %d bytes over the limit %d", c.name, len(got), c.limit)
		}
		if utf8.ValidString(c.in) && !utf8.ValidString(got) {
			t.Errorf("%s: cut split a character", c.name)
		}
	}
}

func TestCutAttributes(t *testing.T) {
	long := strings.Repeat("x", 300)
	var attrs map[string]any
	if err := json.Unmarshal([]byte(`{
		"stack": "`+long+`",
		"http.body": "`+long+`",
		"\"q": "`+long+`",
		"items": [1, {"payload": "`+long+`"}, "short"],
		"n": 12345, "ok": true, "nil": null,
		"`+long+`": "key is long"
	}`), &attrs); err != nil {
		t.Fatal(err)
	}
	got := CutAttributes(attrs, 256)
	want := map[string]int64{
		"stack":           300,
		`"http.body"`:     300,
		`"\"q"`:           300,
		"items.1.payload": 300,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("cut paths %v, want %v", got, want)
	}
	if s := attrs["stack"].(string); len(s) != 256 {
		t.Errorf("stack kept %d bytes", len(s))
	}
	if attrs[long] != "key is long" || attrs["n"] != float64(12345) || attrs["ok"] != true {
		t.Error("a key or a non-string value changed")
	}
	if CutAttributes(attrs, 0) != nil {
		t.Error("limit 0 cut something")
	}
}

func TestEventID_RoundTrip(t *testing.T) {
	for _, id := range []eventID{
		{kind: idPlace, segment: "202605121300", fileID: [6]byte{1, 2, 3, 4, 5, 6}, pos: 4242, ts: 1778592600123456, check: [8]byte{9}},
		{kind: idPlace, segment: "202605121300-late-1", pos: 0, ts: -5},
		{kind: idTime, segment: "202605121300", hint: true, file: 1, row: 77, ts: 1778592600123456, source: "default", rawSum: [12]byte{7}},
		{kind: idTime, ts: 1778592600123456, source: "vector"},
	} {
		s := id.encode()
		if !strings.HasPrefix(s, eventIDPrefix) || len(s) > 100 {
			t.Errorf("encoded %q", s)
		}
		got, err := parseEventID(s)
		if err != nil || got != id {
			t.Errorf("round trip of %+v: %+v, %v", id, got, err)
		}
	}
}

// The page fetch's forms: the UI form selects neither raw nor
// attributes, and decodes message alone; an open segment's cut forms
// take md5(raw) for the time id.
func TestFetchCols_Forms(t *testing.T) {
	ui := fetchColsFor(Request{Form: FormUI, DisplayLimit: 300})
	if ui.prefix != CheckBytes {
		t.Errorf("UI prefix %d, want at least the check's %d", ui.prefix, CheckBytes)
	}
	for _, open := range []bool{false, true} {
		l := ui.list(open, nil)
		if strings.Contains(l, "attributes AS VARCHAR") || strings.Contains(l, ", raw") || strings.Contains(l, "left(raw") {
			t.Errorf("UI list reads raw or attributes: %s", l)
		}
		if strings.Contains(l, "md5(") != open {
			t.Errorf("UI list (open %v): %s", open, l)
		}
	}
	if r := ui.reads(); !reflect.DeepEqual(r, readSet{colMessage: readSelect}) {
		t.Errorf("UI reads %v", r)
	}
	api := fetchColsFor(Request{Form: FormAPI, DisplayLimit: 8192})
	if api.prefix != 8192 || !strings.Contains(api.list(false, nil), "left(raw, 8192)") {
		t.Errorf("API fetch %+v: %s", api, api.list(false, nil))
	}
	if fetchColsFor(Request{Form: FormAPI}) != (fetchCols{}) {
		t.Error("API form with no limit should read every column whole")
	}
	if fetchColsFor(Request{Form: FormUI}).prefix != 0 {
		t.Error("UI form with no limit should read message whole")
	}
}

// The lookup by time reads only what the id's check is made of: no
// attributes, and raw only for a time id.
func TestEventCandidates_Reads(t *testing.T) {
	place := eventID{kind: idPlace}
	tm := eventID{kind: idTime}
	if r := candidateReads(place); !reflect.DeepEqual(r, readSet{colMessage: readSelect}) {
		t.Errorf("place id reads %v", r)
	}
	if r := candidateReads(tm); !reflect.DeepEqual(r, readSet{colMessage: readSelect, colRaw: readSelect}) {
		t.Errorf("time id reads %v", r)
	}
	for _, id := range []eventID{place, tm} {
		c := candidateCols(id, nil)
		if strings.Contains(c, "attributes") || strings.Contains(c, "raw") != (id.kind == idTime) {
			t.Errorf("kind %c: %s", id.kind, c)
		}
	}
}
