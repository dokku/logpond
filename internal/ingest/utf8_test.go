package ingest

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// invalidUTF8Cases are byte strings with invalid UTF-8 of each kind: a
// lone continuation byte, a byte that never appears in UTF-8, a cut-off
// sequence, an overlong encoding, a UTF-16 surrogate and runs of them.
var invalidUTF8Cases = []string{
	"a\x80b",
	"\xff",
	"x\xfe\xfey",
	"cut \xc3",
	"cut \xe2\x82 mid",
	"overlong \xc0\xaf",
	"surrogate \xed\xa0\x80",
	"too big \xf4\x90\x80\x80",
	"mixed é \xff ok ☃ \xc3",
}

// TestReplaceInvalidUTF8_MatchesJSONDecoder checks that a raw line's
// replacement characters are the ones encoding/json puts in the strings
// decoded from it (#323): one U+FFFD per invalid byte.
func TestReplaceInvalidUTF8_MatchesJSONDecoder(t *testing.T) {
	for _, in := range append(invalidUTF8Cases, "valid ascii", "valid é ☃ 𝄞") {
		var want string
		if err := json.Unmarshal([]byte(`"`+in+`"`), &want); err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		got := validUTF8([]byte(in))
		if got != want {
			t.Errorf("%q: got %q, encoding/json decodes %q", in, got, want)
		}
		if !utf8.ValidString(got) {
			t.Errorf("%q: result %q is not valid UTF-8", in, got)
		}
	}
}

// TestExtract_InvalidUTF8 covers invalid bytes in each place a line can
// hold them (#323): only in the raw line (outside any string), in the
// message, in an attribute value, in an attribute key and in the
// service. Every string of the event must come out valid, with the same
// U+FFFD in raw as in the decoded fields.
func TestExtract_InvalidUTF8(t *testing.T) {
	e := newTestExtractor(time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC))
	cases := []struct {
		name, line string
		check      func(t *testing.T, ev Event)
	}{
		{"raw only", "{\"message\":\"ok\"} \xff", func(t *testing.T, ev Event) {
			if ev.RawLine() != "{\"message\":\"ok\"} �" {
				t.Errorf("raw %q", ev.RawLine())
			}
		}},
		{"message", "{\"message\":\"bad \xff\xfe here\"}", func(t *testing.T, ev Event) {
			if ev.Message != "bad �� here" {
				t.Errorf("message %q", ev.Message)
			}
			if !strings.Contains(ev.RawLine(), ev.Message) {
				t.Errorf("raw %q does not hold the message %q", ev.RawLine(), ev.Message)
			}
		}},
		{"attribute value", "{\"message\":\"ok\",\"k\":\"v\xc3\"}", func(t *testing.T, ev Event) {
			if ev.Attributes["k"] != "v�" {
				t.Errorf("attribute %q", ev.Attributes["k"])
			}
			if ev.RawLine() != "{\"message\":\"ok\",\"k\":\"v�\"}" {
				t.Errorf("raw %q", ev.RawLine())
			}
		}},
		{"attribute key", "{\"message\":\"ok\",\"k\xed\xa0\x80\":\"v\"}", func(t *testing.T, ev Event) {
			if ev.Attributes["k���"] != "v" {
				t.Errorf("attributes %v", ev.Attributes)
			}
		}},
		{"service", "{\"message\":\"ok\",\"service\":\"ap\x80i\"}", func(t *testing.T, ev Event) {
			if ev.Service != "ap�i" {
				t.Errorf("service %q", ev.Service)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, err := e.Extract([]byte(tc.line))
			if err != nil {
				t.Fatalf("extract: %v", err)
			}
			for name, s := range map[string]string{
				"raw": ev.RawLine(), "message": ev.Message, "service": ev.Service,
				"host": ev.Host, "level": ev.Level, "attributes": EncodeAttributes(ev.Attributes),
			} {
				if !utf8.ValidString(s) {
					t.Errorf("%s %q is not valid UTF-8", name, s)
				}
			}
			for k := range ev.Attributes {
				if !utf8.ValidString(k) {
					t.Errorf("attribute key %q is not valid UTF-8", k)
				}
			}
			tc.check(t, ev)
		})
	}
}

// TestExtract_ValidRawUnchanged checks that a valid line's raw text is
// kept byte for byte.
func TestExtract_ValidRawUnchanged(t *testing.T) {
	e := newTestExtractor(time.Now())
	line := `{"message":"é ☃ 𝄞 \ud800 escaped"}`
	ev, err := e.Extract([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	if ev.RawLine() != line {
		t.Fatalf("raw %q, want %q", ev.RawLine(), line)
	}
}

// TestDecodeEvent_RepairsInvalidUTF8 checks that a journal record written
// before #323, whose strings can hold invalid UTF-8, replays with valid
// strings, so it no longer fails its batch at every start.
func TestDecodeEvent_RepairsInvalidUTF8(t *testing.T) {
	old := Event{
		Timestamp: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		Service:   "s\xff", Level: "info", Message: "m\xfe", Host: "h\xc3", Source: "default",
		Rest:       "{\"msg\":\"m\xfe\"} \xff",
		Attributes: map[string]any{"k": "v"},
	}
	ev, err := decodeEvent(encodeEvent(7, old))
	if err != nil {
		t.Fatal(err)
	}
	want := Event{
		Timestamp: old.Timestamp, Service: "s�", Level: "info", Message: "m�", Host: "h�",
		Source: "default", Rest: "{\"msg\":\"m�\"} �",
	}
	if ev.Service != want.Service || ev.Message != want.Message || ev.Host != want.Host ||
		ev.RawLine() != want.RawLine() || ev.Level != want.Level || ev.Source != want.Source || !ev.Timestamp.Equal(want.Timestamp) {
		t.Fatalf("decoded %+v, want %+v", ev, want)
	}
	if ev.Attributes["k"] != "v" {
		t.Fatalf("attributes %v", ev.Attributes)
	}
}
