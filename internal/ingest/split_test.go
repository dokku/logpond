package ingest

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
	"unicode/utf8"
)

func splitExtractor(message ...string) *Extractor {
	spec := SourceSpec{Name: "default", Extract: map[string][]string{
		"timestamp": {"timestamp"},
		"level":     {"level"},
		"message":   message,
		"service":   {"service"},
		"host":      {"host"},
	}}
	e := NewExtractor(spec)
	e.Now = func() time.Time { return time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC) }
	return e
}

// An event splits only when its line holds the message as a JSON
// string in the canonical encoding (#143, PRD §7.2); any other event
// keeps its whole line. Either way the line is rebuilt byte for byte.
func TestExtract_Split(t *testing.T) {
	cases := []struct {
		name    string
		paths   []string
		line    string
		message string
		rest    string // "" for a whole-line event
	}{
		{"plain", nil, `{"level":"info","message":"hello","n":1}`, "hello", `{"level":"info","message":,"n":1}`},
		{"last member", nil, `{"n":1,"message":"hello"}`, "hello", `{"n":1,"message":}`},
		{"white space kept", nil, "{ \"n\" : 1 ,\t\"message\" :  \"hello\"  }", "hello", "{ \"n\" : 1 ,\t\"message\" :    }"},
		{"canonical escapes", nil, `{"n":1,"message":"a\"b\\c\nd\te\u0001f/<>&é"}`, "a\"b\\c\nd\te\x01f/<>&é", `{"n":1,"message":}`},
		{"second candidate", []string{"message", "msg"}, `{"n":1,"msg":"hello"}`, "hello", `{"n":1,"msg":}`},
		{"nested path", []string{"log.text"}, `{"log":{"level":"x","text":"hello"},"n":1}`, "hello", `{"log":{"level":"x","text":},"n":1}`},
		{"array index", []string{"items.1.text"}, `{"items":[{"text":"no"},{"text":"hello"}]}`, "hello", `{"items":[{"text":"no"},{"text":}]}`},
		{"quoted segment", []string{`"a.b"`}, `{"a":{"b":"no"},"a.b":"hello"}`, "hello", `{"a":{"b":"no"},"a.b":}`},
		{"escaped key", []string{`"a\"b"`}, `{"x":1,"a\"b":"hello"}`, "hello", `{"x":1,"a\"b":}`},
		{"duplicate key, last wins", nil, `{"message":"first","n":1,"message":"second"}`, "second", `{"message":"first","n":1,"message":}`},
		{"duplicate key, last not canonical", nil, `{"message":"first","message":"sec\u006fnd"}`, "second", ""},
		{"string inside a value before it", nil, `{"a":"\"message\":\"x\"","b":["}",{"message":"no"}],"message":"hello"}`, "hello", `{"a":"\"message\":\"x\"","b":["}",{"message":"no"}],"message":}`},
		{"trailing bytes after the object", nil, `{"n":1,"message":"hello"} trailing "message":"hello"`, "hello", `{"n":1,"message":} trailing "message":"hello"`},
		{"message with a NUL", nil, `{"n":1,"message":"a\u0000b"}`, "a\x00b", `{"n":1,"message":}`},

		{"first member", nil, `{"message":"hello","n":1}`, "hello", `{"message":,"n":1}`},
		{"escaped slash", nil, `{"n":1,"message":"a\/b"}`, "a/b", ""},
		{"unicode escape", nil, `{"n":1,"message":"caf\u00e9"}`, "café", ""},
		{"upper case hex", nil, `{"n":1,"message":"a\u001Fb"}`, "a\x1fb", ""},
		{"long form of a short escape", nil, `{"n":1,"message":"a\u000ab"}`, "a\nb", ""},
		{"surrogate pair", nil, `{"n":1,"message":"\ud83d\ude80"}`, "\U0001F680", ""},
		{"empty message", nil, `{"n":1,"message":""}`, "", ""},
		{"number message", nil, `{"n":1,"message":42}`, "42", ""},
		{"bool message", nil, `{"n":1,"message":true}`, "true", ""},
		{"object message", nil, `{"n":1,"message":{"a":1}}`, `{"a":1}`, ""},
		{"no message", nil, `{"n":1}`, "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			paths := c.paths
			if paths == nil {
				paths = []string{"message"}
			}
			ev, err := splitExtractor(paths...).Extract([]byte(c.line))
			if err != nil {
				t.Fatal(err)
			}
			if ev.Message != c.message {
				t.Fatalf("message = %q, want %q", ev.Message, c.message)
			}
			if got := ev.RawLine(); got != c.line {
				t.Fatalf("line rebuilt as %q, want %q", got, c.line)
			}
			if ev.LineBytes() != len(c.line) {
				t.Fatalf("LineBytes = %d, want %d", ev.LineBytes(), len(c.line))
			}
			if c.rest == "" {
				if ev.IsSplit() || ev.Rest != c.line || ev.SplitAt() != -1 {
					t.Fatalf("split at %d with rest %q, want the whole line", ev.MessageAt, ev.Rest)
				}
				return
			}
			if !ev.IsSplit() || ev.Rest != c.rest {
				t.Fatalf("rest = %q at %d, want %q split", ev.Rest, ev.MessageAt, c.rest)
			}
			if ev.SplitAt() != int(ev.MessageAt) {
				t.Fatalf("SplitAt = %d, want %d", ev.SplitAt(), ev.MessageAt)
			}
		})
	}
}

// A line with invalid UTF-8 is stored with U+FFFD in its place (#323),
// and the split is taken from that stored line, so the stored parts
// rebuild it.
func TestExtract_SplitInvalidUTF8(t *testing.T) {
	for _, line := range []string{
		"{\"k\":\"a\xffb\",\"message\":\"hello\"}",
		"{\"k\":1,\"message\":\"he\xffllo\"}",
		"{\"k\xff\":1,\"message\":\"hello\"}",
	} {
		ev, err := splitExtractor("message").Extract([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		want := validUTF8([]byte(line))
		if got := ev.RawLine(); got != want || !utf8.ValidString(ev.Rest) || !utf8.ValidString(ev.Message) {
			t.Errorf("line %q: rebuilt as %q, want %q", line, got, want)
		}
		if !ev.IsSplit() {
			t.Errorf("line %q: not split", line)
		}
	}
}

// The rules preview shows the line and never splits it.
func TestExtractTrace_DoesNotSplit(t *testing.T) {
	line := `{"n":1,"message":"hello"}`
	ev, _, err := splitExtractor("message").ExtractTrace([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	if ev.IsSplit() || ev.Rest != line || ev.Message != "hello" {
		t.Fatalf("trace event: rest %q at %d", ev.Rest, ev.MessageAt)
	}
}

// The zero offset is a whole-line event, and WholeLine keeps the line.
func TestEvent_WholeLine(t *testing.T) {
	ev := Event{Message: "a\nb", Rest: `{"n":1,"m":}`, MessageAt: 11}
	line := `{"n":1,"m":"a\nb"}`
	if ev.RawLine() != line || !ev.IsSplit() || ev.LineBytes() != len(line) {
		t.Fatalf("split event: line %q", ev.RawLine())
	}
	w := ev.WholeLine()
	if w.IsSplit() || w.Rest != line || w.RawLine() != line || w.SplitAt() != -1 || w.Message != ev.Message {
		t.Fatalf("whole-line copy: %+v", w)
	}
	// Both are charged the whole line (#394).
	if size, wsize := EventSize(ev), EventSize(w); wsize != size {
		t.Fatalf("EventSize %d split, %d whole", size, wsize)
	}
}

// Lines as Vector and Fluent Bit send them (testdata/shippers: the
// same 1,000 application log lines through each, half of them JSON)
// rebuild byte for byte, and the share that splits is what #394
// reports. Vector writes strings as the canonical encoding does, so
// every line with a message splits. Fluent Bit escapes every non-ASCII
// character as \uXXXX, so a message that holds one keeps its line
// whole.
func TestExtract_SplitShippers(t *testing.T) {
	cases := []struct {
		file  string
		paths []string
		split int
	}{
		{"vector.ndjson", []string{"message", "msg"}, wantVectorSplit},
		{"fluent-bit.ndjson", []string{"message", "msg", "log"}, wantFluentBitSplit},
	}
	for _, c := range cases {
		t.Run(c.file, func(t *testing.T) {
			f, err := os.Open(filepath.Join("testdata", "shippers", c.file))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			ex := splitExtractor(c.paths...)
			sc := bufio.NewScanner(f)
			var lines, split int
			for sc.Scan() {
				line := sc.Bytes()
				lines++
				ev, err := ex.Extract(line)
				if err != nil {
					t.Fatalf("line %d: %v", lines, err)
				}
				if ev.Message == "" {
					t.Fatalf("line %d has no message: %s", lines, line)
				}
				if got := ev.RawLine(); got != string(line) {
					t.Fatalf("line %d rebuilt as %q, want %q", lines, got, line)
				}
				if ev.IsSplit() {
					split++
				}
			}
			if err := sc.Err(); err != nil {
				t.Fatal(err)
			}
			t.Logf("%s: %d of %d lines split (%.1f%%)", c.file, split, lines, 100*float64(split)/float64(lines))
			if lines != 1000 || split != c.split {
				t.Fatalf("%d of %d lines split, want %d of 1000", split, lines, c.split)
			}
		})
	}
}

const (
	wantVectorSplit    = 1000
	wantFluentBitSplit = 860
)

// Whatever the bytes, an extracted event rebuilds the line it was
// stored from, and a split event's parts are the line with the
// message's canonical encoding cut out.
func FuzzExtract_SplitRebuilds(f *testing.F) {
	for _, s := range []string{
		`{"message":"hello","n":1}`,
		`{"n":1,"message":"a\"b\\c\nd"}`,
		`{"n":1,"message":"caf\u00e9"}`,
		`{"message":"first","message":"second"}`,
		`{"a":{"message":"x"},"message":"y"} tail`,
		"{\"k\":\"\xff\",\"message\":\"x\"}",
		`{"n":[1,{"message":"x"}],"message":""}`,
	} {
		f.Add([]byte(s))
	}
	ex := splitExtractor("message", "a.message", "n.1.message")
	f.Fuzz(func(t *testing.T, line []byte) {
		ev, err := ex.Extract(line)
		if err != nil {
			return
		}
		want := validUTF8(line)
		if got := ev.RawLine(); got != want {
			t.Fatalf("rebuilt %q, want %q", got, want)
		}
		if ev.LineBytes() != len(want) {
			t.Fatalf("LineBytes %d, want %d", ev.LineBytes(), len(want))
		}
		if !ev.IsSplit() {
			if ev.Rest != want {
				t.Fatalf("whole-line rest %q, want %q", ev.Rest, want)
			}
			return
		}
		at := int(ev.MessageAt)
		enc := AppendCanonicalString(nil, ev.Message)
		if ev.Message == "" || at > len(ev.Rest) || !bytes.Equal([]byte(want[at:at+len(enc)]), enc) {
			t.Fatalf("split at %d of %q does not hold %q", at, want, enc)
		}
	})
}

// isCanonical agrees with the encoder.
func FuzzIsCanonical(f *testing.F) {
	f.Add("a\"b", `"a\"b"`)
	f.Add("a\nb", `"a\u000ab"`)
	f.Add("", `""`)
	f.Fuzz(func(t *testing.T, s, enc string) {
		want := string(AppendCanonicalString(nil, s))
		if !isCanonical(want, s) {
			t.Fatalf("isCanonical(%q, %q) = false", want, s)
		}
		if got := enc != "" && len(enc) >= 2 && isCanonical(enc, s); got != (enc == want) {
			t.Fatalf("isCanonical(%q, %q) = %v", enc, s, got)
		}
	})
}

// The ingest journal keeps its format (#143): a split event is written
// as its whole line in the same seven fields, and replays as a
// whole-line event with the same line and message.
func TestJournal_SplitEventKeepsFormat(t *testing.T) {
	split, err := splitExtractor("message").Extract([]byte(`{"n":1,"message":"a\nb","k":"v"}`))
	if err != nil || !split.IsSplit() {
		t.Fatalf("split %v: %v", split.IsSplit(), err)
	}
	whole := split.WholeLine()
	if !bytes.Equal(encodeEvent(9, split), encodeEvent(9, whole)) {
		t.Fatal("a split event's journal record differs from its whole-line form")
	}
	got, err := decodeEvent(encodeEvent(9, split))
	if err != nil {
		t.Fatal(err)
	}
	if got.IsSplit() || got.RawLine() != split.RawLine() || got.Message != split.Message {
		t.Fatalf("replayed as split %v, line %q, message %q", got.IsSplit(), got.RawLine(), got.Message)
	}
}
