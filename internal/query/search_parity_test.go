package query

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// DuckDB's side of #321's free-text parity: its LOWER is lowerRune for
// every code point; its RE2 reads the non-space class and every class of
// several runes as Go does; and a pattern at the limits runs in time
// linear in the text.

func openParityDB(t *testing.T) *duckdb.Connection {
	t.Helper()
	c, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// allCodePoints is every code point but the surrogates, which DuckDB's
// chr refuses.
const allCodePoints = `SELECT cp FROM range(0, 1114112) t(cp) WHERE cp < 55296 OR cp > 57343`

// lowerRanges is DuckDB's lower, for every code point. A DuckDB whose
// lower knows more letters fails here, and the message has the table to
// paste into lower.go.
func TestLowerRanges_AreDuckDBs(t *testing.T) {
	if testing.Short() {
		t.Skip("reads every code point")
	}
	c := openParityDB(t)
	rows, err := c.DB().QueryContext(context.Background(), `SELECT cp, lower(chr(cp::INTEGER)) FROM (`+allCodePoints+`) ORDER BY cp`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n, bad := 0, 0
	var want []lowerRange
	for rows.Next() {
		var cp int64
		var got string
		if err := rows.Scan(&cp, &got); err != nil {
			t.Fatal(err)
		}
		n++
		r := rune(cp)
		if l := lowerRune(r); got != string(l) {
			if bad++; bad <= 10 {
				t.Errorf("U+%04X: DuckDB's lower is %+q, lowerRune %+q", r, got, l)
			}
		}
		l, size := utf8.DecodeRuneInString(got)
		if size != len(got) {
			t.Fatalf("U+%04X: DuckDB's lower is %+q, not one character", r, got)
		}
		if r < utf8.RuneSelf || l == r {
			continue
		}
		if k := len(want) - 1; k >= 0 && want[k].delta == l-r {
			last := &want[k]
			step := r - last.hi
			if step <= 2 && (last.lo == last.hi || last.step == step) {
				last.hi, last.step = r, step
				continue
			}
		}
		want = append(want, lowerRange{r, r, 1, l - r})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 1112064 {
		t.Errorf("%d code points, want 1112064", n)
	}
	if !slices.Equal(lowerRanges[:], want) {
		var sb strings.Builder
		for i, lr := range want {
			if i%4 == 0 {
				sb.WriteString("\n\t")
			}
			fmt.Fprintf(&sb, "{0x%04X, 0x%04X, %d, %d}, ", lr.lo, lr.hi, lr.step, lr.delta)
		}
		t.Errorf("lowerRanges is not DuckDB's lower: %d code points differ. DuckDB's table:%s", bad, sb.String())
	}
}

// Letters that have a lowercase in Unicode 16 and 17 but not for
// DuckDB (#342): every comparison that ignores case gives the live
// tail's answer in DuckDB too, whatever Go lowers them to.
func TestSearchParity_NewerLetters(t *testing.T) {
	letters := []string{"\u1c89", "\u1c8a", "\ua7cb", "\u0264", "\ua7dc", "\u019b", "\U00010d50", "\U00010d70", "\U00016ea0", "\U00016ebb"}
	c := openParityDB(t)
	ctx := context.Background()
	if _, err := c.DB().ExecContext(ctx, `CREATE TABLE t (message VARCHAR, raw VARCHAR)`); err != nil {
		t.Fatal(err)
	}
	var evs []ingest.Event
	for _, l := range letters {
		ev := ingest.Event{Message: l + "É"}
		if _, err := c.DB().ExecContext(ctx, `INSERT INTO t VALUES (?, '')`, ev.Message); err != nil {
			t.Fatal(err)
		}
		evs = append(evs, ev)
	}
	check := func(name string, where Compiled, match func(ingest.Event) bool) {
		t.Helper()
		for _, ev := range evs {
			var got int
			if err := c.DB().QueryRowContext(ctx, `SELECT count(*) FROM t WHERE message = ? AND (`+where.SQL+`)`, append([]any{ev.Message}, where.Args...)...).Scan(&got); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if want := match(ev); (got == 1) != want {
				t.Errorf("%s on %+q: DuckDB finds %d rows, the live tail matches: %v", name, ev.Message, got, want)
			}
		}
	}
	for _, l := range letters {
		for _, leaf := range []Leaf{
			{Field: "message", Op: OpEq, Value: l + "é"},
			{Field: "message", Op: OpIn, Value: []any{l + "é"}},
			{Field: "message", Op: OpContains, Value: l},
			{Field: "message", Op: OpStartsWith, Value: l},
		} {
			where, err := Compile(leaf)
			if err != nil {
				t.Fatal(err)
			}
			check(fmt.Sprintf("%s %+q", leaf.Op, leaf.Value), where, func(ev ingest.Event) bool { return Match(leaf, ev) })
		}
		for _, search := range []string{l, l + "*é"} {
			check(fmt.Sprintf("search %+q", search), CompileSearch(search), func(ev ingest.Event) bool { return MatchSearch(search, ev) })
		}
	}
	// Two terms DuckDB tells apart are two terms.
	if got := SearchTerms("\u1c89 \u1c8a"); len(got) != 2 {
		t.Errorf("terms %+v, want both letters", got)
	}
}

func TestSearchParity_ClassesInDuckDB(t *testing.T) {
	if testing.Short() {
		t.Skip("reads every code point")
	}
	c := openParityDB(t)
	ctx := context.Background()
	// The non-space class rejects exactly the runes unicode.IsSpace
	// accepts.
	rows, err := c.DB().QueryContext(ctx, `SELECT cp FROM (`+allCodePoints+`) WHERE NOT regexp_matches(chr(cp::INTEGER), ?) ORDER BY cp`, `^`+nonSpaceClass+`$`)
	if err != nil {
		t.Fatal(err)
	}
	var spaces []rune
	for rows.Next() {
		var cp int64
		if err := rows.Scan(&cp); err != nil {
			t.Fatal(err)
		}
		spaces = append(spaces, rune(cp))
	}
	rows.Close()
	var want []rune
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if unicode.IsSpace(r) {
			want = append(want, r)
		}
	}
	if string(spaces) != string(want) {
		t.Errorf("DuckDB's non-space class rejects %U, unicode.IsSpace accepts %U", spaces, want)
	}
	// Each class of several runes matches its members and no member of
	// another class.
	var members []string
	var classes []rune
	seen := map[rune]bool{}
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		if l := lowerRune(r); len(lowerPreimages()[l]) > 0 {
			members = append(members, string(r))
			if !seen[l] {
				seen[l] = true
				classes = append(classes, l)
			}
		}
	}
	if _, err := c.DB().ExecContext(ctx, `CREATE TABLE members AS SELECT unnest(?::VARCHAR[]) AS s`, members); err != nil {
		t.Fatal(err)
	}
	// Patterns are inlined, a few hundred to a statement, so DuckDB
	// compiles each once rather than once a row.
	for start := 0; start < len(classes); start += 200 {
		chunk := classes[start:min(start+200, len(classes))]
		cols := make([]string, len(chunk))
		for i, l := range chunk {
			cols[i] = `regexp_matches(s, '^` + strings.ReplaceAll(plainPattern(string(l)), `'`, `''`) + `$')`
		}
		rows, err := c.DB().QueryContext(ctx, `SELECT s, [`+strings.Join(cols, ", ")+`] FROM members`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var s string
			var got []any
			if err := rows.Scan(&s, &got); err != nil {
				t.Fatal(err)
			}
			for i, l := range chunk {
				if want := lowerRune([]rune(s)[0]) == l; got[i] != want {
					t.Errorf("U+%04X's class on %q: DuckDB %v, want %v", l, s, got[i], want)
				}
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
	}
}

// A term at the regexp limits runs in DuckDB without RE2's slow
// fallback, on text built to keep the most positions live. Measured at
// the limits these run at 4-20ns a byte; RE2's fallback, just past the
// cliff, at 700-15,000ns a byte. The bound sits between.
func TestSearchParity_TimeBoundAtLimits(t *testing.T) {
	if testing.Short() {
		t.Skip("times DuckDB")
	}
	fit := func(prefix, unit, suffix string) string {
		n := 0
		for CheckWildcard(prefix+strings.Repeat(unit, n+1)+suffix) == nil {
			n++
		}
		return prefix + strings.Repeat(unit, n) + suffix
	}
	// plainAt is the longest run of unit that still compiles to a regexp.
	plainAt := func(text string) string {
		n := 1
		for {
			r := []rune(text)
			if n+1 > len(r) {
				break
			}
			if s, _ := searchTermSQL(SearchTerm{Text: string(r[:n+1]) + "Q"}); s != searchRegexpSQL {
				break
			}
			n++
		}
		return string([]rune(text)[:n]) + "Q"
	}
	periodic := strings.Repeat("lorem ipsum d", 32<<10/13+1)[:32<<10]
	omega := strings.Repeat("ω", 16<<10)
	iks := strings.Repeat("kiss sik ikks", 32<<10/13+1)[:32<<10]
	abxd := strings.Repeat("abxd", 8<<10)
	cases := []struct {
		name, text string
		term       SearchTerm
	}{
		{"plain periodic", periodic, SearchTerm{Text: plainAt(periodic)}},
		{"plain omega", omega, SearchTerm{Text: plainAt(omega)}},
		{"plain iks", iks, SearchTerm{Text: plainAt(iks)}},
		{"wildcard ?", abxd, SearchTerm{Text: fit("", "?", "q"), Wildcard: true}},
		{"wildcard ab?d*", abxd, SearchTerm{Text: fit("", "ab?d*", "q"), Wildcard: true}},
		{"wildcard ω?", omega, SearchTerm{Text: fit("", "ω?", "q"), Wildcard: true}},
		{"wildcard **", strings.Repeat("ab ", 11<<10), SearchTerm{Text: fit("a**", "b**", "q"), Wildcard: true}},
	}
	c := openParityDB(t)
	ctx := context.Background()
	if _, err := c.DB().ExecContext(ctx, "SET threads = 1"); err != nil {
		t.Fatal(err)
	}
	const rows = 16
	for _, tc := range cases {
		s, pat := searchTermSQL(tc.term)
		if s != searchRegexpSQL {
			t.Fatalf("%s: compiled to %s", tc.name, s)
		}
		best := time.Hour
		for range 3 {
			start := time.Now()
			var n int
			if err := c.DB().QueryRowContext(ctx, `SELECT count(*) FROM (SELECT ? AS message FROM range(`+strconv.Itoa(rows)+`)) WHERE regexp_matches(message, ?)`, tc.text, pat).Scan(&n); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if n != 0 {
				t.Fatalf("%s: matched", tc.name)
			}
			best = min(best, time.Since(start))
		}
		perByte := float64(best.Nanoseconds()) / float64(rows*len(tc.text))
		t.Logf("%s: %d runes, pattern %d bytes, %.1f ns/B", tc.name, utf8.RuneCountInString(tc.term.Text), len(pat), perByte)
		if perByte > 300 {
			t.Errorf("%s: %.1f ns a byte, want at most 300", tc.name, perByte)
		}
	}
}
