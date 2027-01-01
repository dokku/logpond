package query

import (
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

// foldCorpus mixes ASCII, letters whose lower case changes length or
// leaves ASCII (the Kelvin sign, dotted capital I, sharp s), Greek
// final sigma, CJK, emoji and invalid UTF-8.
var foldCorpus = []string{
	"", "a", "A", "abc", "ABC", "Hello World", "hello", "WORLD", "error: Timeout after 30s",
	"K", "k", "K", "Kelvin", "kelvin", "İstanbul", "istanbul", "i̇stanbul", "ISTANBUL",
	"ß", "SS", "ẞ", "straße", "STRASSE", "Σίσυφος", "ΣΊΣΥΦΟΣ", "σς", "ΣΣ",
	"日本語のログ", "ログ", "😀 smile", "😀", "\xff", "\xffabc", "ab\xfe", "�", "a�",
	"Ᲊ", "ᲊ", "Ɤ", "ɤ", "𐵐", "𐵰",
	"Ǆ", "ǅ", "ǆ", "ﬃ", "FFI", "Ω", "ω", "Ω",
}

// The allocation-free matchers answer exactly as comparing
// lowerText of both sides does, for every pair in the corpus.
func TestFoldMatchesLower(t *testing.T) {
	for _, s := range foldCorpus {
		for _, sub := range foldCorpus {
			ls, lsub := lowerText(s), lowerText(sub)
			if got, want := containsFold(s, sub), strings.Contains(ls, lsub); got != want {
				t.Errorf("containsFold(%q, %q) = %v, want %v", s, sub, got, want)
			}
			if got, want := hasPrefixFold(s, sub), strings.HasPrefix(ls, lsub); got != want {
				t.Errorf("hasPrefixFold(%q, %q) = %v, want %v", s, sub, got, want)
			}
			if got, want := equalFold(s, sub), ls == lsub; got != want {
				t.Errorf("equalFold(%q, %q) = %v, want %v", s, sub, got, want)
			}
		}
	}
}

// Matching a live event against a free-text search and a filter on an
// attribute allocates nothing.
func TestMatchAllocatesNothing(t *testing.T) {
	ev := ingest.Event{
		Service: "api", Message: "GET /users/42 returned 500 after 30ms",
		Rest:       `{"msg":"GET /users/42 returned 500 after 30ms","http":{"status":"500"}}`,
		Attributes: map[string]any{"http": map[string]any{"status": "500", "method": "GET"}},
	}
	n := Group{Op: OpAnd, Children: []Node{
		Leaf{Field: "service", Op: OpEq, Value: "API"},
		Leaf{Field: "attributes.http.method", Op: OpEq, Value: "get"},
		Leaf{Field: "message", Op: OpContains, Value: "RETURNED"},
	}}
	allocs := testing.AllocsPerRun(100, func() {
		if !MatchSearch("Returned 500", ev) || !Match(n, ev) {
			t.Fatal("no match")
		}
	})
	if allocs != 0 {
		t.Errorf("%v allocations a match, want 0", allocs)
	}
}

func BenchmarkMatchSearch(b *testing.B) {
	ev := ingest.Event{Message: strings.Repeat("lorem ipsum dolor sit amet ", 40) + "Needle", Rest: strings.Repeat("x", 4096) + "NEEDLE"}
	b.Run("fold", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			MatchSearch("needle", ev)
		}
	})
	b.Run("lower", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			needle := strings.ToLower("needle")
			_ = strings.Contains(strings.ToLower(ev.Message), needle) || strings.Contains(strings.ToLower(ev.RawLine()), needle)
		}
	})
}
