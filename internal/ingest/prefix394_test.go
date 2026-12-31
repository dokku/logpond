package ingest

import (
	"strings"
	"testing"
)

// RawLinePrefix is a true start of the line, and at least limit bytes
// of it when the line is that long, for split and whole-line events.
func TestEvent_RawLinePrefix(t *testing.T) {
	e := NewExtractor(SourceSpec{Name: "s", Extract: map[string][]string{"message": {"msg"}}})
	for _, line := range []string{
		`{"a":"` + strings.Repeat("x", 40) + `","msg":"caf\u00e9 \"quoted\"\n` + strings.Repeat("é", 30) + `","z":"` + strings.Repeat("y", 40) + `"}`,
		`{"msg":"m","z":"` + strings.Repeat("é", 50) + `"}`,
		`{"msg":"` + strings.Repeat("\\n", 50) + `"}`,
		`{"n":1,"z":"` + strings.Repeat("é", 50) + `"}`,
		`{"msg":"caf\u00e9 written with an escape ` + strings.Repeat("w", 40) + `"}`,
	} {
		ev, err := e.Extract([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		for _, whole := range []bool{false, true} {
			if whole {
				ev = ev.WholeLine()
			}
			if ev.RawLine() != line || ev.LineBytes() != len(line) {
				t.Fatalf("line %q: rebuilt %q, %d bytes", line, ev.RawLine(), ev.LineBytes())
			}
			for limit := 0; limit <= len(line)+5; limit++ {
				got := ev.RawLinePrefix(limit)
				// A message that starts past the limit is not put back.
				if ev.IsSplit() && ev.SplitAt() >= limit && len(got) != limit {
					t.Fatalf("limit %d, message at %d: a prefix of %d bytes", limit, ev.SplitAt(), len(got))
				}
				if !strings.HasPrefix(line, got) || len(got) < min(limit, len(line)) {
					t.Fatalf("split=%v limit %d: prefix %q of %q", ev.IsSplit(), limit, got, line)
				}
			}
		}
	}
}
