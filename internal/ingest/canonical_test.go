package ingest

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

// The canonical encoding is fixed for good (#143, PRD §7.2): stored
// rows are rebuilt with it, so these bytes may never change.
func TestCanonicalString_Golden(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", `""`},
		{"plain text", `"plain text"`},
		{`say "hi"`, `"say \"hi\""`},
		{`C:\temp`, `"C:\\temp"`},
		{"a\bb\fc\nd\re\tf", `"a\bb\fc\nd\re\tf"`},
		{"\x00\x01\x1f", `"\u0000\u0001\u001f"`},
		{"\x0b\x0e\x1a\x1b", `"\u000b\u000e\u001a\u001b"`},
		{"\x7f", "\"\x7f\""},
		{"a/b <tag> & more", `"a/b <tag> & more"`},
		{"line\u2028sep\u2029end", "\"line\u2028sep\u2029end\""},
		{"café ☕ 日本語 🎉", `"café ☕ 日本語 🎉"`},
		{"\ufffd", "\"\ufffd\""},
		{"bad \xff\xfe bytes", "\"bad \xff\xfe bytes\""},
		{`\"`, `"\\\""`},
	} {
		if got := string(AppendCanonicalString(nil, c.in)); got != c.want {
			t.Errorf("%q: got %s, want %s", c.in, got, c.want)
		}
		if n := CanonicalStringLen(c.in); n != len(c.want) {
			t.Errorf("%q: length %d, want %d", c.in, n, len(c.want))
		}
	}
	if got := string(AppendCanonicalString([]byte("x="), "y")); got != `x="y"` {
		t.Errorf("append: %s", got)
	}
}

// Every code point encodes to the bytes the rule gives, to a string
// encoding/json decodes back to it, and to CanonicalStringLen bytes.
func TestCanonicalString_EveryCodePoint(t *testing.T) {
	short := map[rune]string{'"': `\"`, '\\': `\\`, '\b': `\b`, '\f': `\f`, '\n': `\n`, '\r': `\r`, '\t': `\t`}
	var buf []byte
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		s := string(r)
		want := s
		if e, ok := short[r]; ok {
			want = e
		} else if r < 0x20 {
			want = fmt.Sprintf(`\u%04x`, r)
		}
		buf = AppendCanonicalString(buf[:0], s)
		if string(buf) != `"`+want+`"` {
			t.Fatalf("U+%04X: got %s, want \"%s\"", r, buf, want)
		}
		if CanonicalStringLen(s) != len(buf) {
			t.Fatalf("U+%04X: length %d, want %d", r, CanonicalStringLen(s), len(buf))
		}
		var back string
		if err := json.Unmarshal(buf, &back); err != nil || back != s {
			t.Fatalf("U+%04X: decodes to %q, %v", r, back, err)
		}
	}
}

func TestRebuildLine(t *testing.T) {
	msg := "héllo \"wörld\"\n"
	enc := string(AppendCanonicalString(nil, msg))
	line := `{"ünï":"before","msg":` + enc + `,"after":1}`
	at := strings.Index(line, enc)
	rest := line[:at] + line[at+len(enc):]
	if got := RebuildLine(msg, rest, at); got != line {
		t.Errorf("split: %q", got)
	}
	if got := RebuildLine("ignored", line, -1); got != line {
		t.Errorf("whole line: %q", got)
	}
	if got := RebuildLine("m", "ab", 9); got != `ab"m"` {
		t.Errorf("offset past the end: %q", got)
	}
	// The message at the very start and the very end of rest.
	if got := RebuildLine("m", "tail", 0); got != `"m"tail` {
		t.Errorf("at 0: %q", got)
	}
	if got := RebuildLine("m", "head", 4); got != `head"m"` {
		t.Errorf("at the end: %q", got)
	}
}

// RebuildLinePrefix, given the first n characters of each part, has
// the line's first n characters: the line cut at any length agrees
// with it.
func TestRebuildLinePrefix(t *testing.T) {
	msgs := []string{"m", "héllo \"wörld\"\n and more text", strings.Repeat("é", 50), "a\\b\x01c"}
	fronts := []string{``, `{"ünï":"before","msg":`, `{"pad":"` + strings.Repeat("x", 40) + `","msg":`}
	backs := []string{``, `}`, `,"after":"` + strings.Repeat("ÿ", 30) + `"}`}
	firstChars := func(s string, n int) string {
		r := []rune(s)
		if len(r) > n {
			r = r[:n]
		}
		return string(r)
	}
	for _, msg := range msgs {
		for _, front := range fronts {
			for _, back := range backs {
				enc := string(AppendCanonicalString(nil, msg))
				line, rest, at := front+enc+back, front+back, len(front)
				for n := 1; n <= utf8.RuneCountInString(line)+2; n++ {
					m, r := firstChars(msg, n), firstChars(rest, n)
					got := RebuildLinePrefix(m, m == msg, r, at)
					if !strings.HasPrefix(line, got) {
						t.Fatalf("n=%d %q: %q is not a prefix of the line", n, line, got)
					}
					if got != line && utf8.RuneCountInString(got) < n {
						t.Fatalf("n=%d %q: prefix %q is shorter than n", n, line, got)
					}
				}
				if got := RebuildLinePrefix(msg, true, rest, at); got != line {
					t.Fatalf("whole parts: %q, want %q", got, line)
				}
			}
		}
	}
	if got := RebuildLinePrefix("", true, "whole", -1); got != "whole" {
		t.Errorf("whole line: %q", got)
	}
}

func FuzzRebuildLine(f *testing.F) {
	f.Add("msg", `{"a":1,`, `}`)
	f.Add("q\"\\\n\x00", "é", "ÿ")
	f.Fuzz(func(t *testing.T, msg, front, back string) {
		enc := string(AppendCanonicalString(nil, msg))
		if got := RebuildLine(msg, front+back, len(front)); got != front+enc+back {
			t.Fatalf("got %q", got)
		}
	})
}

func TestEvent_RawLine(t *testing.T) {
	if got := (Event{Rest: `{"a":1}`}).RawLine(); got != `{"a":1}` {
		t.Errorf("RawLine: %q", got)
	}
}

// The whole-parts prefix is the whole line, and an offset past rest's
// end, which no stored row has, puts the message at the end.
func FuzzRebuildLinePrefix(f *testing.F) {
	f.Add("msg", `{"a":1,`, `}`)
	f.Add("q\"\\\n\x00", "é", "ÿ")
	f.Fuzz(func(t *testing.T, msg, front, back string) {
		want := RebuildLine(msg, front+back, len(front))
		if got := RebuildLinePrefix(msg, true, front+back, len(front)); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})
}

func TestRebuildLine_OffsetPastEnd(t *testing.T) {
	if got := RebuildLine("m", "ab", 5); got != `ab"m"` {
		t.Errorf("got %q", got)
	}
}
