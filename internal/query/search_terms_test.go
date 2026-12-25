package query

import (
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

func pt(s string) SearchTerm { return SearchTerm{Text: s} }
func wt(s string) SearchTerm { return SearchTerm{Text: s, Wildcard: true} }

func TestSearchTerms(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want []SearchTerm
	}{
		{"", nil},
		{"   \t\n", nil},
		{"timeout", []SearchTerm{pt("timeout")}},
		{"connection refused", []SearchTerm{pt("connection"), pt("refused")}},
		{"  connection \t refused\n", []SearchTerm{pt("connection"), pt("refused")}},
		{`"connection refused"`, []SearchTerm{pt("connection refused")}},
		{`"connection refused" timeout`, []SearchTerm{pt("connection refused"), pt("timeout")}},
		// A quote ends a word and starts a phrase, as in the search bar.
		{`timeout"connection refused"`, []SearchTerm{pt("timeout"), pt("connection refused")}},
		{`"a"b`, []SearchTerm{pt("a"), pt("b")}},
		{`"say \"hi\""`, []SearchTerm{pt(`say "hi"`)}},
		{`"C:\\temp"`, []SearchTerm{pt(`C:\temp`)}},
		{`"a\nb"`, []SearchTerm{pt(`a\nb`)}},
		{`C:\temp`, []SearchTerm{pt(`C:\temp`)}},
		{`" error "`, []SearchTerm{pt(" error ")}},
		{`"" "  " x`, []SearchTerm{pt("x")}},
		{"\u00a0 x", []SearchTerm{pt("x")}},
		{`"unclosed phrase`, []SearchTerm{pt("unclosed phrase")}},
		{`"trailing\`, []SearchTerm{pt(`trailing\`)}},
		{`Error error ERROR "error"`, []SearchTerm{pt("Error")}},
		{`café CAFÉ naïve`, []SearchTerm{pt("café"), pt("naïve")}},
		// Wildcards and escapes in words (#321).
		{`err* conn?ction`, []SearchTerm{wt("err*"), wt("conn?ction")}},
		{`a\*b`, []SearchTerm{pt("a*b")}},
		{`a\?b a\\b`, []SearchTerm{pt("a?b"), pt(`a\b`)}},
		{`a\*b*`, []SearchTerm{wt(`a\*b*`)}},
		{`C:\temp*`, []SearchTerm{wt(`C:\temp*`)}},
		{`* ** *** x`, []SearchTerm{pt("x")}},
		{`\*`, []SearchTerm{pt("*")}},
		{`"a*b"`, []SearchTerm{pt("a*b")}},
		{`err* ERR*`, []SearchTerm{wt("err*")}},
		{`err* "err*"`, []SearchTerm{wt("err*"), pt("err*")}},
		{`trailing\`, []SearchTerm{pt(`trailing\`)}},
	}
	for _, c := range cases {
		if got := SearchTerms(c.in); !reflect.DeepEqual(got, c.want) {
			t.Errorf("SearchTerms(%q) = %+v, want %+v", c.in, got, c.want)
		}
	}
}

// A term written by FormatSearchTerm reads back as that one term.
func TestFormatSearchTerm(t *testing.T) {
	t.Parallel()
	cases := []struct {
		term SearchTerm
		want string
	}{
		{pt("timeout"), "timeout"},
		{pt("user=alice"), "user=alice"},
		{pt(`C:\temp`), `"C:\\temp"`},
		{pt("connection refused"), `"connection refused"`},
		{pt(`a"b`), `"a\"b"`},
		{pt(`C:\temp dir`), `"C:\\temp dir"`},
		{pt(" error "), `" error "`},
		{pt("tab\there"), "\"tab\there\""},
		{pt("a*b"), `"a*b"`},
		{pt("a?"), `"a?"`},
		{wt("err*"), "err*"},
		{wt(`a\*b*`), `a\*b*`},
		{wt(`a\\b*`), `a\\b*`},
		{wt(`C:\temp*`), `C:\temp*`},
		{wt(`a**b`), `a**b`},
	}
	for _, c := range cases {
		got := FormatSearchTerm(c.term)
		if got != c.want {
			t.Errorf("FormatSearchTerm(%+v) = %q, want %q", c.term, got, c.want)
		}
		if back := SearchTerms(got); !reflect.DeepEqual(back, []SearchTerm{c.term}) {
			t.Errorf("SearchTerms(%q) = %+v, want [%+v]", got, back, c.term)
		}
	}
}

// JoinSearch keeps each side's terms, wildcard escapes included, and an
// open quote or trailing backslash on one side can't take in the other.
func TestJoinSearch(t *testing.T) {
	t.Parallel()
	cases := []struct{ a, b, want string }{
		{"", "", ""},
		{"a", "", "a"},
		{"", "b", "b"},
		{"a b", `"c d"`, `a b "c d"`},
		{`"open`, "b", `open b`},
		{`"open phrase`, "b", `"open phrase" b`},
		{`"trailing\`, "b", `"trailing\\" b`},
		{`a\*b*`, `C:\temp*`, `a\*b* C:\temp*`},
		{`a\\b*`, `**`, `a\\b*`},
		{`x a**b`, `""`, `x a**b`},
		{`x x`, `X`, `x x X`},
	}
	for _, c := range cases {
		got := JoinSearch(c.a, c.b)
		if got != c.want {
			t.Errorf("JoinSearch(%q, %q) = %q, want %q", c.a, c.b, got, c.want)
		}
		want := append(AllSearchTerms(c.a), AllSearchTerms(c.b)...)
		if back := AllSearchTerms(got); !reflect.DeepEqual(back, want) && (len(back) > 0 || len(want) > 0) {
			t.Errorf("JoinSearch(%q, %q) = %q reads as %+v, want %+v", c.a, c.b, got, back, want)
		}
	}
}

func TestValidateSearch(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", MaxSearchPositions-1) + "?"
	for _, ok := range []string{"", "a b", `"x"`, long, long + "*", "*" + long, `"` + long + `a"`, strings.Repeat("a", 1<<16)} {
		if err := ValidateSearch(ok); err != nil {
			t.Errorf("ValidateSearch(%.40q): %v", ok, err)
		}
	}
	for _, bad := range []string{"a\xffb", "\"\xc3\"", long + "a", strings.Repeat("?", 400)} {
		if err := ValidateSearch(bad); !errors.Is(err, ErrInvalidSearch) {
			t.Errorf("ValidateSearch(%.40q) = %v, want ErrInvalidSearch", bad, err)
		}
	}
}

func TestCompileSearchTerms(t *testing.T) {
	t.Parallel()
	if c := CompileSearch(`  "" * `); c.SQL != "" || c.Args != nil {
		t.Errorf("blank search compiled to %q %v", c.SQL, c.Args)
	}
	c := CompileSearch(`Connection "Was Refused" connection`)
	if want := searchRegexpSQL + " AND " + searchRegexpSQL; c.SQL != want {
		t.Errorf("SQL = %q, want %q", c.SQL, want)
	}
	if len(c.Args) != 4 || c.Args[0] != c.Args[1] || c.Args[2] != c.Args[3] {
		t.Errorf("Args = %v", c.Args)
	}
	if c.CanRuleOut() {
		t.Error("a search alone rules out row groups")
	}
	// A plain term past either limit uses contains(LOWER).
	for _, term := range []string{
		strings.Repeat("A", MaxSearchPositions),
		strings.Repeat("Ω", 255),
	} {
		if c := CompileSearch(`"` + term + `"`); c.SQL != searchRegexpSQL {
			t.Errorf("a term at the limits compiled to %q", c.SQL)
		}
	}
	for _, term := range []string{
		strings.Repeat("A", MaxSearchPositions+1),
		strings.Repeat("Ω", 400), // 400 runes, a 9.6KB pattern
	} {
		c := CompileSearch(`"` + term + `"`)
		if c.SQL != searchContainsSQL || c.Args[0] != strings.ToLower(term) {
			t.Errorf("a term past the limits compiled to %q", c.SQL)
		}
	}
}

func TestSearchPatterns(t *testing.T) {
	t.Parallel()
	const ns = `[^\s\v\x{85}\p{Z}]`
	cases := map[string]string{
		`a.b`:    `[aA]\.[bB]`,
		`ik`:     `[iI\x{130}][kK\x{212a}]`,
		`1+1`:    `1\+1`,
		`a\*b*c`: `[aA]\*[bB]` + ns + `*[cC]`,
		`a?b`:    `[aA]` + ns + `[bB]`,
		`a**b`:   `[aA](?s:.)*[bB]`,
		`*a***`:  `[aA]`,
		`a*?**b`: `[aA]` + ns + `*` + ns + `(?s:.)*[bB]`,
	}
	for in, want := range cases {
		terms := SearchTerms(in)
		if len(terms) != 1 {
			t.Fatalf("%q: %d terms", in, len(terms))
		}
		_, got := searchTermSQL(terms[0])
		if got != want {
			t.Errorf("%q: pattern %q, want %q", in, got, want)
		}
	}
}

// Matching an event against several terms allocates nothing, prepared
// or not, as long as no plain term holds an escape; a prepared wildcard
// term allocates nothing either.
func TestSearchTermsAllocateNothing(t *testing.T) {
	ev := ingest.Event{
		Message: "GET /users/42 returned 500 after 30ms: connection refused",
		Rest:    `{"msg":"GET /users/42 returned 500","café":"naïve"}`,
	}
	search := `returned "connection refused" café NAÏVE 500`
	q := PrepareSearch(search)
	allocs := testing.AllocsPerRun(100, func() {
		if !MatchSearch(search, ev) || !q.Match(ev) {
			t.Fatal("no match")
		}
	})
	if allocs != 0 {
		t.Errorf("%v allocations a match, want 0", allocs)
	}
	long := strings.Repeat("u?", 100) // two words of state
	ev2 := ingest.Event{Message: strings.Repeat("ux", 200) + " ok", Rest: "{}"}
	wq := PrepareSearch(`ret*ed c?nn**used ` + long + ` caf? naï*`)
	ev.Message += " " + ev2.Message
	allocs = testing.AllocsPerRun(100, func() {
		if !wq.Match(ev) {
			t.Fatal("no wildcard match")
		}
	})
	if allocs != 0 {
		t.Errorf("%v allocations a wildcard match, want 0", allocs)
	}
}

func BenchmarkSearchTerms(b *testing.B) {
	words := []string{"lorem", "ipsum", "dolor", "amet", "consectetur", "adipiscing", "elit", "sed"}
	for _, size := range []int{1 << 10, 32 << 10} {
		msg := strings.Repeat("lorem ipsum dolor sit amet consectetur adipiscing elit sed ", size/59+1)[:size]
		ev := ingest.Event{Message: msg, Rest: `{"msg":"` + msg + `"}`}
		nonASCII := ingest.Event{Message: strings.Repeat("ошибка ", size/13+1)[:size], Rest: "{}"}
		for _, n := range []int{1, 2, 4, 8} {
			// Every term matches near the end, so each is read in full.
			terms := make([]string, n)
			wild := make([]string, n)
			for i := range terms {
				terms[i] = words[i] + "X"
				wild[i] = words[i][:2] + "*X"
			}
			tail := " " + strings.Join(terms, " ")
			e := ingest.Event{Message: ev.Message + tail, Rest: ev.RawLine()}
			q := PrepareSearch(strings.Join(terms, " "))
			b.Run(sizeName(size)+"/ascii/"+strconv.Itoa(n), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(e.Message) + len(e.RawLine())))
				for range b.N {
					if !q.Match(e) {
						b.Fatal("no match")
					}
				}
			})
			wq := PrepareSearch(strings.Join(wild, " "))
			b.Run(sizeName(size)+"/wildcard/"+strconv.Itoa(n), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(e.Message) + len(e.RawLine())))
				for range b.N {
					if !wq.Match(e) {
						b.Fatal("no match")
					}
				}
			})
			nt := make([]string, n)
			for i := range nt {
				nt[i] = "ошибкаЯ" + strconv.Itoa(i)
			}
			ne := ingest.Event{Message: nonASCII.Message + " " + strings.Join(nt, " "), Rest: nonASCII.RawLine()}
			nq := PrepareSearch(strings.Join(nt, " "))
			b.Run(sizeName(size)+"/nonascii/"+strconv.Itoa(n), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(ne.Message) + len(ne.RawLine())))
				for range b.N {
					if !nq.Match(ne) {
						b.Fatal("no match")
					}
				}
			})
		}
	}
}

func sizeName(n int) string { return strconv.Itoa(n>>10) + "KB" }
