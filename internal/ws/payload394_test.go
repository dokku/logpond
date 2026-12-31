package ws

import (
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// A tail frame's cut line is the whole line cut at the limit, and its
// recorded length the whole line's, though only the start is built
// (#394).
func TestEventToPayload_CutLineIsTheLinesStart(t *testing.T) {
	e := ingest.NewExtractor(ingest.SourceSpec{Name: "s", Extract: map[string][]string{"message": {"msg"}}})
	for _, line := range []string{
		`{"a":"` + strings.Repeat("é", 20) + `","msg":"said \"hi\"\n` + strings.Repeat("é", 30) + `","z":"` + strings.Repeat("y", 40) + `"}`,
		`{"msg":"m","z":"` + strings.Repeat("é", 50) + `"}`,
		`{"n":1,"z":"` + strings.Repeat("é", 50) + `"}`,
	} {
		ev, err := e.Extract([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		for _, whole := range []bool{false, true} {
			if whole {
				ev = ev.WholeLine()
			}
			for limit := int64(1); limit <= int64(len(line))+2; limit++ {
				got := eventToPayload(EventFrame{Event: ev, BodyLimit: limit})
				want := query.CutText(line, limit)
				if got.Raw != want {
					t.Fatalf("split=%v limit %d: raw %q, want %q", ev.IsSplit(), limit, got.Raw, want)
				}
				cut := got.Truncated != nil && got.Truncated.Raw > 0
				if cut != (int64(len(line)) > limit) || (cut && got.Truncated.Raw != int64(len(line))) {
					t.Fatalf("split=%v limit %d: truncated %+v for a line of %d bytes", ev.IsSplit(), limit, got.Truncated, len(line))
				}
			}
		}
		if got := eventToPayload(EventFrame{Event: ev}); got.Raw != line {
			t.Fatalf("no limit: raw %q", got.Raw)
		}
	}
}
