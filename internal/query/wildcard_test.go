package query

import (
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"
)

// The live tail's Shift-And automaton and SQL's RE2 pattern for a
// wildcard word must agree (#321). Go's regexp reads the same pattern
// syntax as RE2, so it is the oracle here; search_parity_test.go checks
// DuckDB's RE2 against the same classes.

var (
	wildTextRunes = []string{"a", "b", "A", "B", "k", "K", "\u212a", "i", "I", "\u0130", "\u0131", "ß", "ẞ", "σ", "Σ", "ς", "é", "É",
		" ", "\t", "\n", "\u00a0", "\u3000", "\u0085", "\v", "*", "?", "\\", ".", "\xff", "\xc3"}
	wildWordRunes = []string{"a", "b", "A", "k", "K", "i", "\u0130", "σ", "ς", "é", "ß", ".", "?", "?", "*", "*", "**", `\*`, `\?`, `\\`}
)

func randomFrom(r *rand.Rand, alphabet []string, n int) string {
	var sb strings.Builder
	for range n {
		sb.WriteString(alphabet[r.IntN(len(alphabet))])
	}
	return sb.String()
}

// wildOracle reports, with Go's regexp over the SQL pattern, whether
// word matches s.
func wildOracle(t *testing.T, word, s string) bool {
	t.Helper()
	elems := parseWildcard(word)
	re, err := regexp.Compile(wildPattern(elems))
	if err != nil {
		t.Fatalf("%q: pattern %q: %v", word, wildPattern(elems), err)
	}
	return re.MatchString(s)
}

func TestWildcard_AgreesWithRegexp(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(321, 1))
	n := 20000
	if testing.Short() {
		n = 2000
	}
	for i := range n {
		word := randomFrom(r, wildWordRunes, 1+r.IntN(6))
		if !HasWildcard(word) {
			word += "?"
		}
		elems := parseWildcard(word)
		if len(elems) == 0 {
			continue
		}
		m := newWildMatcher(elems)
		for range 5 {
			s := randomFrom(r, wildTextRunes, r.IntN(24))
			if got, want := m.in(s), wildOracle(t, word, s); got != want {
				t.Fatalf("case %d: %q in %q = %v, regexp says %v", i, word, s, got, want)
			}
		}
	}
}

// Patterns around the word boundaries of the automaton's state (64, 128
// and 192 positions) agree too.
func TestWildcard_MultiWordAgreesWithRegexp(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(321, 2))
	for _, size := range []int{62, 63, 64, 65, 66, 127, 128, 129, 191, 192, 193, MaxSearchPositions - 1, MaxSearchPositions} {
		for range 40 {
			// Mostly literals and ?, so long patterns still match
			// sometimes; the text is built from the word.
			var w strings.Builder
			for j := 0; j < size; j++ {
				switch x := r.IntN(10); {
				case x < 5:
					w.WriteString([]string{"a", "b", "K"}[r.IntN(3)])
				case x < 8:
					w.WriteString("?")
				case x < 9 && j > 0 && j < size-1:
					w.WriteString("*")
				default:
					w.WriteString("a")
				}
			}
			word := w.String()
			if !HasWildcard(word) {
				word = "?" + word[1:]
			}
			elems := parseWildcard(word)
			m := newWildMatcher(elems)
			for range 4 {
				var s strings.Builder
				for j := 0; j < size+r.IntN(size); j++ {
					s.WriteString([]string{"a", "b", "k", "\u212a", "x", " ", "aa", "ab"}[r.IntN(8)])
				}
				text := s.String()
				if got, want := m.in(text), wildOracle(t, word, text); got != want {
					t.Fatalf("%d positions: %q in %q = %v, regexp says %v", len(elems), word, text, got, want)
				}
			}
			// A text built to match: each ? an x, each * a run.
			var s strings.Builder
			for _, e := range elems {
				switch e.kind {
				case wLit:
					s.WriteRune(e.r)
				case wAny:
					s.WriteString("x")
				case wStar, wDStar:
					s.WriteString(strings.Repeat("y", r.IntN(3)))
				}
			}
			text := "pre " + s.String() + " post"
			if !m.in(text) || !wildOracle(t, word, text) {
				t.Fatalf("%d positions: %q not in %q (automaton %v)", len(elems), word, text, m.in(text))
			}
		}
	}
}

func TestWildcard_Semantics(t *testing.T) {
	t.Parallel()
	cases := []struct {
		word, s string
		want    bool
	}{
		{"err*", "an error here", true},
		{"err*", "ERROR", true},
		{"e?r", "ear", true},
		{"e?r", "e r", false},
		{"e?r", "e\u00a0r", false},
		{"e?r", "e\u3000r", false},
		{"e?r", "eér", true},
		{"conn*ed", "connection refused", false},
		{"conn**ed", "connection refused", true},
		{"conn**ed", "conn\nrefused", true},
		{"a*b", "a b", false},
		{"a*b", "axxb", true},
		{"a*b", "ab", true},
		{"a?b", "ab", false},
		{`a\*b*`, "a*bc", true},
		{`a\*b*`, "axbc", false},
		{`a\?b?`, "a?bc", true},
		{`a\\b?`, `a\bc`, true},
		{`C:\temp*`, `C:\temporary`, true},
		{"i?tanbul", "İstanbul", true},
		{"?stanbul", "İstanbul", true},
		{"İ*", "istanbul", true},
		{"kel*", "\u212aelvin", true},
		{"stra?e", "STRAẞE", true},
		{"σ?φ*", "ΣΟΦΟΣ", true},
		{"a?", "a\xff", true},
	}
	for _, c := range cases {
		m := newWildMatcher(parseWildcard(c.word))
		if got := m.in(c.s); got != c.want {
			t.Errorf("%q in %q = %v, want %v", c.word, c.s, got, c.want)
		}
		if got := wildOracle(t, c.word, c.s); got != c.want {
			t.Errorf("regexp: %q in %q = %v, want %v", c.word, c.s, got, c.want)
		}
	}
}

// The automaton costs a constant amount a rune of text for any pattern
// up to the limits: these are the inputs that made Go's regexp slow (a
// pattern of many positions over text that keeps most of them live),
// at the limits. The bound is several times the automaton's cost (about
// 45ns a byte at the position cap) and far below Go's regexp's (about
// 580ns a byte at 81 positions, growing with the pattern). Under the
// race detector the cases still run but the bound isn't checked.
func TestWildcard_TimeBound(t *testing.T) {
	cases := []struct {
		name, word, text string
	}{
		{"positions", fitWildcard("", "ab", "?q"), strings.Repeat("ab", 16<<10)},
		{"abxd", fitWildcard("", "ab?d*", "q"), strings.Repeat("abxd", 8<<10)},
		{"question marks", fitWildcard("", "?", "q"), strings.Repeat("abxd", 8<<10)},
		{"double stars", fitWildcard("a**", "b**", "q"), strings.Repeat("ab ", 11<<10)},
		{"non-ASCII", fitWildcard("", "é?", "q"), strings.Repeat("éx", 16<<10)},
		{"one word", strings.Repeat("ab?d*", 12) + "q", strings.Repeat("abxd", 8<<10)},
	}
	for _, c := range cases {
		if err := ValidateSearch(c.word); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		q := PrepareSearch(c.word)
		if q.terms[0].wild == nil {
			t.Fatalf("%s: not a wildcard term", c.name)
		}
		best := time.Hour
		for range 5 {
			start := time.Now()
			if q.terms[0].in(c.text) {
				t.Fatalf("%s: matched", c.name)
			}
			best = min(best, time.Since(start))
		}
		perByte := float64(best.Nanoseconds()) / float64(len(c.text))
		t.Logf("%s: %d positions, %.1f ns/B", c.name, len(parseWildcard(c.word)), perByte)
		// The race detector slows the automaton about 8 times, past the
		// bound on most cases. The matcher's work a rune is fixed, so it
		// has no step count to assert instead; the bound is checked
		// without -race.
		if perByte > 150 && !raceEnabled {
			t.Errorf("%s: %.1f ns a byte, want at most 150", c.name, perByte)
		}
	}
}

// One past either limit is refused, so no prepared term runs past it.
func TestWildcard_Cap(t *testing.T) {
	t.Parallel()
	at := strings.Repeat("a", MaxSearchPositions-1) + "?"
	if n := WildcardPositions(at); n != MaxSearchPositions {
		t.Fatalf("positions = %d", n)
	}
	if ValidateSearch(at) != nil || ValidateSearch("*"+at+"**") != nil {
		t.Error("the position cap itself is refused")
	}
	if ValidateSearch(at+"a") == nil {
		t.Error("one position past the cap is accepted")
	}
	qs := fitWildcard("", "?", "")
	if len(wildPattern(parseWildcard(qs))) > MaxSearchPattern || ValidateSearch(qs) != nil {
		t.Error("the pattern cap itself is refused")
	}
	if ValidateSearch(qs+"?") == nil {
		t.Error("one ? past the pattern cap is accepted")
	}
	// A stored word past the cap is matched as its literal text, in the
	// live tail and in SQL.
	for _, over := range []string{at + "a", qs + "?"} {
		q := PrepareSearch(over)
		if q.terms[0].wild != nil || !q.terms[0].in("x"+over) {
			t.Errorf("%.20q… past the cap isn't its literal text", over)
		}
		if c := CompileSearch(over); c.SQL != searchRegexpSQL && c.SQL != searchContainsSQL {
			t.Errorf("%.20q… compiled to %s", over, c.SQL)
		}
	}
}

// fitWildcard returns prefix, unit as many times as CheckWildcard
// allows, then suffix: a word at one of the limits.
func fitWildcard(prefix, unit, suffix string) string {
	n := 0
	for CheckWildcard(prefix+strings.Repeat(unit, n+1)+suffix) == nil {
		n++
	}
	return prefix + strings.Repeat(unit, n) + suffix
}

func TestWildcard_Parse(t *testing.T) {
	t.Parallel()
	got := parseWildcard(`**a*?***b\*c**`)
	want := []wElem{{wLit, 'a'}, {wStar, 0}, {wAny, 0}, {wDStar, 0}, {wLit, 'b'}, {wLit, '*'}, {wLit, 'c'}}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

// Every rune's class pattern matches exactly the runes with its lower
// case, and the non-space class exactly the runes unicode.IsSpace
// rejects.
func TestSearchPattern_AllCodePoints(t *testing.T) {
	t.Parallel()
	ns := regexp.MustCompile(`^` + nonSpaceClass + `$`)
	byLower := map[rune][]rune{}
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		s := string(r)
		if ns.MatchString(s) == unicode.IsSpace(r) {
			t.Errorf("U+%04X: non-space class says %v, IsSpace %v", r, ns.MatchString(s), unicode.IsSpace(r))
		}
		byLower[unicode.ToLower(r)] = append(byLower[unicode.ToLower(r)], r)
	}
	for l, members := range byLower {
		p := plainPattern(string(l))
		if len(members) == 1 {
			if regexp.QuoteMeta(string(l)) != p && !(l == 0 && p == `\x{0}`) {
				t.Errorf("U+%04X: pattern %q for a rune of its own", l, p)
			}
			continue
		}
		re := regexp.MustCompile(`^` + p + `$`)
		for _, m := range members {
			if !re.MatchString(string(m)) {
				t.Errorf("U+%04X: %q doesn't match U+%04X", l, p, m)
			}
			// Each member's own pattern is the same class.
			if plainPattern(string(m)) != p {
				t.Errorf("U+%04X: pattern %q, its lower case's %q", m, plainPattern(string(m)), p)
			}
		}
		for _, other := range []rune{l + 1, l - 1, unicode.ToUpper(l + 1), unicode.SimpleFold(l)} {
			if utf8.ValidRune(other) && unicode.ToLower(other) != l && re.MatchString(string(other)) {
				t.Errorf("U+%04X: %q matches U+%04X", l, p, other)
			}
		}
	}
}
