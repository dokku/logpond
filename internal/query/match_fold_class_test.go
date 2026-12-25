package query

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/ingest"
)

// The tests here pin #316's class scan against the same oracles as
// #315's tests: the rune loop and strings.Contains of both sides
// lowered, term by term.

// lowerPreimages holds, for every rune, exactly the other runes
// unicode.ToLower maps to it, and unicode.ToLower is idempotent, so a
// class always holds its own lowercase.
func TestFoldClassPreimages(t *testing.T) {
	want := map[rune][]rune{}
	for r := rune(0); r <= unicode.MaxRune; r++ {
		l := unicode.ToLower(r)
		if unicode.ToLower(l) != l {
			t.Fatalf("ToLower(ToLower(%U)) = %U, not %U", r, unicode.ToLower(l), l)
		}
		if l != r {
			want[l] = append(want[l], r)
		}
	}
	got := lowerPreimages()
	if len(got) != len(want) {
		t.Fatalf("%d runes have preimages, want %d", len(got), len(want))
	}
	for l, rs := range want {
		g := slices.Clone(got[l])
		slices.Sort(g)
		if !slices.Equal(g, rs) {
			t.Errorf("preimages of %U = %U, want %U", l, g, rs)
		}
	}
}

// The classes whose runes differ in length end a run. The list pins them
// for each Unicode version Go has shipped them in, so a version that
// adds one is seen: an unknown version fails rather than skips (#339).
func TestFoldMixedWidthClasses(t *testing.T) {
	want, ok := mixedWidthClasses[unicode.Version]
	var got []rune
	seen := map[rune]bool{}
	for r := rune(0); r <= unicode.MaxRune; r++ {
		l := unicode.ToLower(r)
		if seen[l] {
			continue
		}
		seen[l] = true
		class, _ := foldClass(l)
		for _, c := range class {
			if utf8.RuneLen(c) != utf8.RuneLen(class[0]) {
				got = append(got, l)
				break
			}
		}
	}
	slices.Sort(got)
	if !ok {
		t.Fatalf("no mixed-width classes pinned for Unicode %s; this toolchain's are %q", unicode.Version, string(got))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("mixed-width classes on Unicode %s:\n got %q\nwant %q", unicode.Version, string(got), string(want))
	}
}

// mixedWidthClasses is keyed by unicode.Version. Unicode 17.0 (Go 1.27)
// adds ɤ and ƛ, the lowercase of the 3-byte U+A7CB and U+A7DC.
var mixedWidthClasses = map[string][]rune{
	"15.0.0": []rune("ikßåȿɀɐɑɒɜɡɥɦɪɫɬɱɽʂʇʝʞωⱥⱦ"),
	"17.0.0": []rune("ikßåƛȿɀɐɑɒɜɡɤɥɦɪɫɬɱɽʂʇʝʞωⱥⱦ"),
}

// Decoding backward from a rune start gives the runes decoding forward
// gave, in reverse, invalid and truncated sequences included: verify
// steps back over the runes before the run.
func TestFoldDecodeBackwardAgrees(t *testing.T) {
	r := rand.New(rand.NewPCG(316, 2))
	frags := []string{"a", "é", "İ", "K", "ш", "エ", "😀", "\xff", "\xc3", "\xa9", "\xe2\x84", "\xf0\x9f\x98", "\x80", "\xbf", "\xc0\x80", "\xed\xa0\x80", "\xf4\x90\x80\x80"}
	for range 20000 {
		s := foldGen(r, frags, r.IntN(16))
		var starts []int
		var runes []rune
		for i := 0; i < len(s); {
			c, w := utf8.DecodeRuneInString(s[i:])
			starts = append(starts, i)
			runes = append(runes, c)
			i += w
		}
		starts = append(starts, len(s))
		for k, end := range starts {
			i := end
			for j := k - 1; j >= 0; j-- {
				c, w := utf8.DecodeLastRuneInString(s[:i])
				if c != runes[j] || i-w != starts[j] {
					t.Fatalf("%q from %d: rune %d backward is %U at %d, forward %U at %d", s, end, j, c, i-w, runes[j], starts[j])
				}
				i -= w
			}
		}
	}
}

func TestFoldClassCases(t *testing.T) {
	for _, c := range []struct{ s, sub string }{
		// The run at the start, the middle and the end of the term, with
		// mixed-width classes around it.
		{"Café", "café"}, {"xCAFÉx", "café"}, {"cafÉ", "CAFÉ"}, {"café", "café"},
		{"İstanbul'da", "istanbul'da"}, {"istanbul", "İstanbul"}, {"ISTANBUL", "İstanbul"}, {"ıstanbul", "istanbul"},
		{"300K", "300k"}, {"300K", "300K"}, {"Kelvin", "kelvin"}, {"kafka KAFKA", "kafka"}, {"KafKa", "kafka"},
		{"STRAẞE", "straße"}, {"strasse", "straße"}, {"STRASSE", "straße"},
		{"10 Ω", "10 ω"}, {"10 Ω", "10 ω"}, {"Ångström", "ångström"}, {"Ångström", "Ångström"},
		{"Ⱥb", "ⱥb"}, {"ⱥb", "Ⱥb"}, {"xȺȺy", "xⱥⱥy"}, {"ɐⱯ", "Ɐɐ"},
		{"ΣΟΦΟΣ", "σοφος"}, {"σοφος", "ΣΟΦΟΣ"}, {"σοφoς", "σοφος"}, {"ǅungla", "ǆungla"}, {"Ǆungla", "ǅungla"},
		// Cyrillic: р-я and Р-Я differ in their lead byte.
		{"ОШИБКА", "ошибка"}, {"ОшИбКа", "ошибка"}, {"ошибки", "ошибка"}, {"Ошибся ошибка", "ОШИБКА"}, {"рЯ", "Ря"}, {"РЯ", "ря"},
		// Caseless: matched exactly.
		{"エラー", "エラー"}, {"エラ ー", "エラー"}, {"エラ\xffー", "エラー"}, {"\xe3エラー", "エラー"}, {"エラーx", "エラーX"},
		// U+FFFD in the term matches any invalid byte and U+FFFD itself.
		{"é\xffa", "é�a"}, {"é�a", "é\xffa"}, {"é\xc3a", "é�a"}, {"\xe2\x84é", "��é"}, {"\xe2\x84é", "�é"},
		// Candidates inside a multi-byte rune, and truncated sequences
		// beside the run.
		{"\xc3\xa9", "é"}, {"\xa9", "é"}, {"\xc3é", "é"}, {"é\xa9", "é"}, {"\xd1\x88", "ш"}, {"\xd0\x88", "ш"}, {"\x88", "ш"},
		{"x\xe2\x84\xaa", "xk"}, {"x\xe2\x84", "xk"}, {"\xc4\xb0x", "ix"}, {"\xc4x", "ix"},
		// Backward steps over runes of other widths.
		{"aİé", "aié"}, {"İİé", "iié"}, {"KKé", "kké"}, {"ẞé", "ßé"}, {"\xffé", "�é"}, {"😀é", "😀é"},
		// No run at all: only mixed-width classes.
		{"İK", "ik"}, {"IKẞ", "ikß"}, {"\xff\xfe", "��"},
		{"", "é"}, {"é", "éé"}, {"ab", "é"},
	} {
		checkFold(t, c.s, c.sub)
	}
}

// Random texts and terms over the runes that make the class scan's
// cases: mixed-width classes, Cyrillic, caseless runes, U+FFFD and
// invalid bytes, and dense texts that run the budget out.
func TestFoldClassRandom(t *testing.T) {
	r := rand.New(rand.NewPCG(316, 1))
	tricky := []string{"i", "I", "İ", "ı", "k", "K", "K", "ß", "ẞ", "ω", "Ω", "Ω", "å", "Å", "Å", "ⱥ", "Ⱥ",
		"σ", "Σ", "ς", "ǅ", "ǆ", "Ǆ", "�", "\xff", "\xc3", "\xe2\x84", "é", "É", "e", "a", "A", "ш", "Ш", "р", "Р", "о", "エ", "ラ", "ー", " ", "-"}
	cyr := []string{"о", "О", "ш", "Ш", "и", "б", "к", "К", "а", "р", "Я", "я", " ", "\xd0", "\xd1"}
	dense := []string{"é", "É", "é", "e", "a"}
	denseMixed := []string{"é", "é", "i", "İ", "a", "K", "\xff"}
	cut := func(s string, maxLen int) string {
		a := r.IntN(len(s))
		sub := s[a : a+1+r.IntN(min(maxLen, len(s)-a))]
		if r.IntN(2) == 0 {
			sub = strings.ToUpper(sub)
		}
		return sub
	}
	n := 300000
	if testing.Short() {
		n = 30000
	}
	for it := range n {
		var s, sub string
		switch it % 4 {
		case 0:
			s, sub = foldGen(r, tricky, r.IntN(60)), foldGen(r, tricky, 1+r.IntN(5))
		case 1:
			s = foldGen(r, tricky, 1+r.IntN(80))
			sub = cut(s, 16)
		case 2:
			s, sub = foldGen(r, cyr, r.IntN(120)), foldGen(r, cyr, 1+r.IntN(6))
			if r.IntN(2) == 0 && s != "" {
				sub = cut(s, 20)
			}
		case 3:
			alpha := dense
			if it%8 == 7 {
				alpha = denseMixed
			}
			s, sub = foldGen(r, alpha, r.IntN(600)), foldGen(r, alpha, 1+r.IntN(30))
			if r.IntN(3) == 0 && s != "" {
				sub = cut(s, 40)
			}
		}
		checkFold(t, s, sub)
	}
}

// searchOracle is #321's answer for a search: every term in the message
// or raw, a plain term as strings.Contains of both sides lowered and a
// wildcard word by the regexp of its SQL pattern; a wildcard word past
// the limits is its literal text.
func searchOracle(t *testing.T, search string, ev ingest.Event) bool {
	t.Helper()
	for _, term := range SearchTerms(search) {
		in := func(s string) bool { return lowerContains(s, term.Text) }
		switch {
		case term.Wildcard && CheckWildcard(term.Text) != nil:
			lit := unescapeWord(term.Text)
			in = func(s string) bool { return lowerContains(s, lit) }
		case term.Wildcard:
			in = func(s string) bool { return wildOracle(t, term.Text, s) }
		}
		if !in(ev.Message) && !in(ev.RawLine()) {
			return false
		}
	}
	return true
}

// Searches of several terms, plain and wildcard, with non-ASCII and i/k
// terms, answer term by term as the oracles do (#321's paths).
func TestSearchClassScanRandom(t *testing.T) {
	r := rand.New(rand.NewPCG(316, 3))
	text := []string{"i", "I", "İ", "k", "K", "K", "é", "É", "e", "ш", "Ш", "о", "О", "エ", "ラ", "ー", "ß", "ẞ", "a", "b", " ", ":", "\xff"}
	word := []string{"i", "I", "İ", "k", "K", "é", "É", "e", "ш", "Ш", "о", "エ", "ラ", "ß", "a", "b", ":"}
	n := 40000
	if testing.Short() {
		n = 5000
	}
	for it := range n {
		var parts []string
		for range 1 + r.IntN(4) {
			w := foldGen(r, word, 1+r.IntN(5))
			switch r.IntN(3) {
			case 0:
				parts = append(parts, FormatSearchTerm(SearchTerm{Text: w}))
			case 1:
				parts = append(parts, FormatSearchTerm(SearchTerm{Text: w + " " + foldGen(r, word, 1+r.IntN(3))}))
			default:
				// A wildcard word: a ? or * inside it.
				k := 1 + r.IntN(len(w))
				parts = append(parts, w[:k]+[]string{"?", "*", "**"}[r.IntN(3)]+foldGen(r, word, 1+r.IntN(3)))
			}
		}
		search := strings.Join(parts, " ")
		q := PrepareSearch(search)
		for range 4 {
			ev := ingest.Event{Message: foldGen(r, text, r.IntN(40)), Rest: foldGen(r, text, r.IntN(40))}
			if r.IntN(3) == 0 {
				// Build the event from the terms, so all of them match often.
				var sb strings.Builder
				for _, term := range SearchTerms(search) {
					sb.WriteString(strings.ToUpper(strings.NewReplacer("?", "x", "*", "", `\`, "").Replace(term.Text)))
					sb.WriteString(foldGen(r, text, r.IntN(3)))
				}
				ev.Message = sb.String()
			}
			if got, want := q.Match(ev), searchOracle(t, search, ev); got != want {
				t.Fatalf("case %d: %q on %q / %q = %v, want %v", it, search, ev.Message, ev.RawLine(), got, want)
			}
		}
	}
}

func FuzzSearch(f *testing.F) {
	for _, c := range [][3]string{
		{`"café" timeout`, "CAFÉ İstanbul TIMEOUT", "{}"},
		{`"ошибка" "エラー"`, "ОШИБКА", "エラー"},
		{`kaf?a i*k`, "KAFKA İK", ""},
		{`"é\xffa"`, "é�a", ""},
	} {
		f.Add(c[0], c[1], c[2])
	}
	f.Fuzz(func(t *testing.T, search, msg, raw string) {
		if !utf8.ValidString(search) || ValidateSearch(search) != nil {
			return
		}
		ev := ingest.Event{Message: msg, Rest: raw}
		if got, want := PrepareSearch(search).Match(ev), searchOracle(t, search, ev); got != want {
			t.Fatalf("%q on %q / %q = %v, want %v", search, msg, raw, got, want)
		}
	})
}

// Matching with the class scan allocates nothing.
func TestFoldClassAllocatesNothing(t *testing.T) {
	text := strings.Repeat("hello wörld ошибки エラ ", 100)
	tr := "İK" + text
	ev := ingest.Event{Message: text, Rest: tr}
	for _, search := range []string{`"café"`, `"ошибка"`, `"エラー"`, "timeout", "kafka", `"ik"`, `é?a`, `"ошибка" timeout "エラー"`} {
		q := PrepareSearch(search)
		if a := testing.AllocsPerRun(20, func() { q.Match(ev) }); a != 0 {
			t.Errorf("%s: %v allocations, want 0", search, a)
		}
	}
}

// The KMP fallback starts maxPre bytes before the candidate where the
// budget ran out, not minPre: a failed candidate can sit inside the
// prefix of the true match (ê's trail mask, AA|8A, takes the second byte
// of İ or the last of the Kelvin sign) right where the budget runs out
// (#316 plan review). With minPre, "xiiêê" on 16 "Xêê", "z" and "xİİêê"
// is missed.
func TestFoldClassFallbackBacksOffMaxPre(t *testing.T) {
	checkFold(t, strings.Repeat("Xêê", 16)+"z"+"xİİêê", "xiiêê")
	if !prepareTerm("xiiêê").in(strings.Repeat("Xêê", 16) + "z" + "xİİêê") {
		t.Fatal("missed the match behind the fallback start")
	}
	k := "K"
	units := []string{"Xêê", "xêê", "êê", k + "êê", "aêê", "Xê", "ê"}
	terms := []string{"x" + k + k + "êê", "xkkêê", "xkêê", "xxkkêê", "xiiêê", "x��êê", "�êê"}
	tails := []string{"xKKêê", "X" + k + k + "ÊÊ", "x" + k + k + "êê", "xİİêê", "xx" + k + k + "êê", "x" + k + "êê", "x\xff\xffêê", "x�\xffêê", "\xf0\x9f\x98êê"}
	step := 1
	if testing.Short() {
		step = 7
	}
	for _, term := range terms {
		for _, u := range units {
			for n := 0; n < 300; n += step {
				for _, tail := range tails {
					for pad := 0; pad < 4; pad++ {
						checkFoldFast(t, strings.Repeat(u, n)+strings.Repeat("z", pad)+tail, term)
					}
				}
			}
		}
	}
}

// foldMutateCase upper-, lower- or title-cases each rune of s at random,
// keeping invalid bytes.
func foldMutateCase(r *rand.Rand, s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		c, w := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && w == 1 {
			b.WriteByte(s[i])
			i++
			continue
		}
		i += w
		switch r.IntN(4) {
		case 0:
			c = unicode.ToUpper(c)
		case 1:
			c = unicode.ToLower(c)
		case 2:
			c = unicode.ToTitle(c)
		}
		b.WriteRune(c)
	}
	return b.String()
}

// Every lowercase that another rune lowers to, written as each rune of
// its class, between other runes and invalid bytes, and with the last
// byte of the encoding moved by up to 2 (the neighbouring runes and
// broken sequences), from the plan review.
func TestFoldClassEveryClass(t *testing.T) {
	if testing.Short() {
		t.Skip("about 3.8M checks")
	}
	seen := map[rune]bool{}
	var ps []rune
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if l := unicode.ToLower(r); l != r && !seen[l] {
			seen[l] = true
			ps = append(ps, l)
		}
	}
	ctx := []string{"", "\xff", "\xe2\x84", "İ", "�"}
	for _, p := range ps {
		members := append([]rune{p}, lowerPreimages()[p]...)
		for _, a := range []string{"", "�", "İ"} {
			for _, b := range []string{"", "ш", "\xff"} {
				term := a + string(p) + b
				for _, m := range members {
					for _, c1 := range ctx {
						for _, c2 := range ctx {
							checkFoldFast(t, c1+strings.ToUpper(a)+string(m)+strings.ToUpper(b)+c2, term)
							enc := []byte(string(m))
							for d := -2; d <= 2; d++ {
								e := slices.Clone(enc)
								e[len(e)-1] = byte(int(e[len(e)-1]) + d)
								checkFoldFast(t, c1+a+string(e)+b+c2, term)
							}
						}
					}
				}
			}
		}
	}
}

// checkFoldFast is checkFold against the strings.ToLower oracle only.
func checkFoldFast(t *testing.T, s, sub string) {
	t.Helper()
	want := lowerContains(s, sub)
	if got := prepareTerm(sub).in(s); got != want {
		t.Fatalf("Search(%q).in(%q) = %v, want %v", sub, s, got, want)
	}
	if got := containsFold(s, sub); got != want {
		t.Fatalf("containsFold(%q, %q) = %v, want %v", s, sub, got, want)
	}
}

// Terms cut from the text with each rune's case changed, and texts
// recased around a term, over alphabets the plan review built: astral
// runes, halfwidth katakana, ToTitle forms, surrogates and runes past
// U+10FFFF.
func TestFoldClassRecased(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 316))
	frags := []string{
		"a", "A", "i", "I", "k", "K", "s", "S", "x", " ", "1",
		"é", "É", "è", "ß", "ẞ", "ſ", "ı", "İ", "K", "Å", "å", "Å", "Ω", "ω", "Ω",
		"Σ", "σ", "ς", "ǅ", "Ǆ", "ǆ", "Ⱥ", "ⱥ", "Ȿ", "ȿ", "ɐ", "Ɐ",
		"ш", "Ш", "р", "Р", "я", "Я", "ё", "Ё", "о", "О",
		"エ", "ラ", "ー", "ｴ", "错", "😀", "𐐀", "𐐨",
		"�", "\xff", "\xfe", "\xc3", "\xa9", "\x80", "\xbf", "\xe2\x84", "\xf0\x9f\x98",
		"\xc0\x80", "\xed\xa0\x80", "\xf4\x90\x80\x80", "\xe3\x82", "\xd0", "\xd1",
	}
	alphs := [][]string{
		frags,
		{"é", "É", "e", "\xc3", "\xa9", "x"},
		{"ш", "Ш", "щ", "\xd1", "\xd0", "\x88", "\xa8"},
		{"i", "I", "İ", "ı", "k", "K", "m"},
		{"エ", "ラ", "ー", "\xe3\x82", "\xa8", "x"},
		{"�", "\xff", "a", "é", "\xef\xbf", "\xbd"},
		{"ǅ", "Ǆ", "ǆ", "Ǉ", "a"},
		{"Σ", "σ", "ς", "s"},
	}
	n := 600000
	if testing.Short() {
		n = 60000
	}
	for range n {
		al := alphs[r.IntN(len(alphs))]
		s := foldGen(r, al, r.IntN(40))
		var sub string
		switch r.IntN(3) {
		case 0:
			sub = foldGen(r, al, 1+r.IntN(5))
		case 1:
			if s == "" {
				continue
			}
			i := r.IntN(len(s))
			sub = foldMutateCase(r, s[i:i+1+r.IntN(len(s)-i)])
		case 2:
			if s == "" {
				continue
			}
			i := r.IntN(len(s))
			sub = s[i : i+1+r.IntN(len(s)-i)]
			s = foldMutateCase(r, s)
		}
		checkFoldFast(t, s, sub)
	}
}

// Dense periodic texts with prefixes of mixed-width runes, so the
// budget runs out and KMP finishes, often after backing off maxPre.
func TestFoldClassBudget(t *testing.T) {
	r := rand.New(rand.NewPCG(2, 316))
	n := 20000
	if testing.Short() {
		n = 2000
	}
	for range n {
		al := [][]string{
			{"é", "É", "x"},
			{"ш", "Ш", "щ"},
			{"i", "İ", "m", "K", "k"},
			{"\xff", "�", "é", "a"},
			{"ß", "ẞ", "ss", "é"},
		}[r.IntN(5)]
		unit := foldGen(r, al, 1+r.IntN(4))
		s := strings.Repeat(unit, 50+r.IntN(400)) + foldGen(r, al, r.IntN(10))
		pre := foldGen(r, []string{"İ", "K", "ß", "�", "\xff", "i", "k", "ω"}, r.IntN(6))
		var sub string
		if r.IntN(2) == 0 {
			sub = pre + strings.Repeat(unit, 1+r.IntN(6)) + foldGen(r, al, r.IntN(3))
		} else {
			i := r.IntN(len(s))
			sub = foldMutateCase(r, s[i:min(len(s), i+1+r.IntN(80))])
			if r.IntN(2) == 0 {
				sub = pre + sub
			}
		}
		checkFoldFast(t, s, sub)
	}
}

// A verify stops where the budget runs out and hands the rest to KMP,
// which still finds a match that starts at or before that candidate: a
// match right after long near misses, a long term matching at the start
// of the text, and a match behind a mixed-width prefix (PR review).
func TestFoldClassStoppedVerifyHandsOver(t *testing.T) {
	long := strings.Repeat("é", 300) + "è"
	upper := strings.ToUpper(long)
	miss := strings.Repeat("É", 300) + "X"
	pre := "ii" + strings.Repeat("é", 200) + "è"
	for _, c := range []struct {
		s, sub string
		want   bool
	}{
		{strings.Repeat(miss, 3) + upper, long, true},
		{strings.Repeat(miss, 3) + miss, long, false},
		{upper + "zzz", long, true},
		{"a" + upper, long, true},
		{strings.Repeat("İI"+strings.Repeat("É", 200)+"x", 4) + "İI" + strings.Repeat("É", 200) + "È", pre, true},
		{strings.Repeat("İI"+strings.Repeat("É", 200)+"x", 4), pre, false},
		{strings.Repeat("é", 70) + "\xff" + strings.Repeat("é", 70), strings.Repeat("é", 70) + "�" + strings.Repeat("é", 70), true},
	} {
		if got := prepareTerm(c.sub).in(c.s); got != c.want {
			t.Errorf("%.20q… in %.20q…: %v, want %v", c.sub, c.s, got, c.want)
		}
		checkFold(t, c.s, c.sub)
	}
}

// A failed verify stops where the budget runs out, so the class scan
// compares no more than 64 + p/4 runes in failed verifies (plus one for
// the verify that went over) before it gives up at p, and KMP picks up
// no earlier than about maxPre bytes before p. Without the cut-off,
// #315's 16,000-rune Thue-Morse term's first verify compared about
// 15,700 runes before the budget was checked, and KMP then read the
// whole text anyway (9.8ns a byte against KMP's 5.1, PR review). The
// time this costs is left to BenchmarkContainsFold.
func TestFoldClassBudgetWork(t *testing.T) {
	cases := foldWorstCases()
	long := strings.Repeat("é", 300) + "è"
	miss := strings.Repeat("É", 300) + "X"
	pre := "ii" + strings.Repeat("é", 200) + "è"
	cases = append(cases,
		foldCase{"long-misses", strings.Repeat(miss, 4), long},
		foldCase{"long-at-start", strings.ToUpper(long) + "zzz", long},
		foldCase{"long-prefix-misses", strings.Repeat("İI"+strings.Repeat("É", 200)+"x", 5), pre},
	)
	mustGiveUp := map[string]bool{
		"thue-morse-runes/16000": true,
		"periodic-runes/16000":   true,
		"guard-i/32000":          true,
		"long-misses":            true,
		"long-prefix-misses":     true,
	}
	for _, c := range cases {
		ft := prepareTerm(c.sub).fold
		if ft == nil || !ft.run {
			continue
		}
		_, from, spent := ft.classScan(c.s)
		if from < 0 {
			if mustGiveUp[c.name] {
				t.Errorf("%s: the class scan answered, want it to give up", c.name)
			}
			continue
		}
		delete(mustGiveUp, c.name)
		if budget := 64 + from/4 + 1; spent > budget {
			t.Errorf("%s: gave up at %d after %d runes, budget %d", c.name, from, spent, budget)
		}
		if r := ft.restart(c.s, from); r > from || r < from-ft.maxPre-(utf8.UTFMax-1) {
			t.Errorf("%s: gave up at %d, KMP restarts at %d (maxPre %d)", c.name, from, r, ft.maxPre)
		}
	}
	for name := range mustGiveUp {
		t.Errorf("%s: did not give up", name)
	}
}
