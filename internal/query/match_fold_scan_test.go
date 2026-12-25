package query

import (
	"fmt"
	"math/bits"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/ingest"
)

// The tests here pin #315's containsFold against two oracles: the rune
// loop it replaced, and strings.Contains of both sides lowered.

// runeLoopContainsFold is containsFold as it was before #315: prefixFold
// at every rune of s.
func runeLoopContainsFold(s, sub string) bool {
	if sub == "" {
		return true
	}
	for i := 0; i < len(s); {
		if _, ok := prefixFold(s[i:], sub); ok {
			return true
		}
		_, w := utf8.DecodeRuneInString(s[i:])
		i += w
	}
	return false
}

func lowerContains(s, sub string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(sub))
}

// checkFold fails t when containsFold, a prepared term over a single
// field, or the oracles disagree on sub in s.
func checkFold(t testing.TB, s, sub string) {
	t.Helper()
	want := runeLoopContainsFold(s, sub)
	if got := containsFold(s, sub); got != want {
		t.Fatalf("containsFold(%q, %q) = %v, want %v", s, sub, got, want)
	}
	if sub != "" {
		if got := prepareTerm(sub).in(s); got != want {
			t.Fatalf("Search(%q).in(%q) = %v, want %v", sub, s, got, want)
		}
	}
	if o := lowerContains(s, sub); o != want {
		t.Fatalf("strings.ToLower oracle on (%q, %q) = %v, rune loop %v", s, sub, o, want)
	}
}

// The only runes outside ASCII whose lowercase is ASCII are U+0130 and
// U+212A, which the byte scan's guard is built on.
func TestFoldRunesLoweringToASCII(t *testing.T) {
	var got []rune
	for r := rune(utf8.RuneSelf); r <= unicode.MaxRune; r++ {
		if unicode.ToLower(r) < utf8.RuneSelf {
			got = append(got, r)
		}
	}
	if len(got) != 2 || got[0] != 0x130 || got[1] != 0x212a {
		t.Fatalf("runes lowering to ASCII: %U, want [U+0130 U+212A]", got)
	}
}

func foldGen(r *rand.Rand, alpha []string, n int) string {
	var sb strings.Builder
	for range n {
		sb.WriteString(alpha[r.IntN(len(alpha))])
	}
	return sb.String()
}

// Random texts and terms over small alphabets, so matches, near misses,
// dense anchors (the switch to the eight-at-a-time scan), the İ/K guard,
// invalid bytes and the KMP fallback all come up on every run.
func TestFoldRandom(t *testing.T) {
	r := rand.New(rand.NewPCG(315, 1))
	wide := []string{"a", "A", "b", "B", "e", "k", "K", "i", "I", "İ", "K", "1", "0", " ", "\"", ":", "é", "É", "x", "-", "\xff", "\xc4", "\xe2\x84", "Ⱥ", "ⱥ", "Σ", "ς", "σ", "ı", "ſ", "s", "S"}
	small := []string{"a", "A", "e", "E", "1", "-", "k", "i", "İ", "K", "\xff"}
	runes := []string{"a", "A", "Ⱥ", "ⱥ", "ȿ", "Ȿ", "ɐ", "Ɐ", "İ", "i", "I", "K", "k", "\xff", "\xc4", "\xe2\x84", "\xf0\x9f", "é", "É", "Σ", "ς", "ẞ", "ß", "ǅ", "ǆ", "Ǆ"}
	dense := []string{"a", "A", "a", "a", "e"}
	denseRunes := []string{"a", "A", "a", "a", "e", "é", "İ", "K", "k", "\xff"}
	cut := func(s string, maxLen int) string {
		a := r.IntN(len(s))
		sub := s[a : a+1+r.IntN(min(maxLen, len(s)-a))]
		if r.IntN(2) == 0 {
			sub = strings.ToUpper(sub)
		}
		return sub
	}
	for it := range 400000 {
		var s, sub string
		switch it % 5 {
		case 0:
			s, sub = foldGen(r, wide, r.IntN(80)), foldGen(r, wide, 1+r.IntN(5))
		case 1:
			s, sub = foldGen(r, small, r.IntN(200)), foldGen(r, small, 1+r.IntN(12))
		case 2:
			s = foldGen(r, small, 1+r.IntN(120))
			sub = cut(s, 16)
		case 3:
			s, sub = foldGen(r, runes, r.IntN(60)), foldGen(r, runes, 1+r.IntN(6))
			if r.IntN(3) == 0 && s != "" {
				sub = cut(s, 12)
			}
		case 4:
			// Long dense texts: the budget runs out and KMP finishes.
			alpha := dense
			if it%2 == 1 {
				alpha = denseRunes
			}
			s, sub = foldGen(r, alpha, r.IntN(600)), foldGen(r, alpha, 1+r.IntN(30))
			if r.IntN(3) == 0 && s != "" {
				sub = cut(s, 30)
			}
		}
		checkFold(t, s, sub)
	}
}

func TestFoldCases(t *testing.T) {
	for _, c := range []struct{ s, sub string }{
		// Lowercase changes byte length: the term is longer than the text.
		{"Ⱥ", "ⱥ"}, {"ⱥ", "Ⱥ"}, {"xȺ", "xⱥ"},
		{"İstanbul", "istanbul"}, {"5 K", "5 k"}, {"5 K", "5 K"}, {"aİ", "ai"}, {"ıI", "ii"}, {"ſ", "s"},
		{"ς", "Σ"}, {"σ", "Σ"}, {"\xff", "�"}, {"\xffa", "�A"},
		// Truncated sequences next to i/k terms.
		{"\xc4i", "i"}, {"\xe2\x84k", "K"}, {"\xc4\xb0", "i"}, {"\xe2\x84\xaa", "k"},
		{"abc", ""}, {"", ""}, {"", "a"}, {"ab", "abc"},
		{"0123456789abcdefXYZ", "xyz"}, {"0123456789abcdef-1", "f-1"},
		// A dense anchor forces the switch to the eight-at-a-time scan.
		{strings.Repeat("-", 200) + "a-b", "A-B"}, {strings.Repeat("\"", 300) + "\"q", "\"Q"},
		{strings.Repeat("1a", 500) + "1b", "1B"},
	} {
		checkFold(t, c.s, c.sub)
	}
	// A match at every position of texts of 1-40 bytes, for terms of 1-9
	// bytes: the last eight start positions take the byte-by-byte tail.
	for size := 1; size <= 40; size++ {
		for n := 1; n <= size && n <= 9; n++ {
			for p := 0; p+n <= size; p++ {
				b := []byte(strings.Repeat("z", size))
				for k := 0; k < n; k++ {
					b[p+k] = "Ab1-Cd2"[k%7]
				}
				sub := strings.ToLower("Ab1-Cd2Ab1-"[:n])
				if !containsFold(string(b), sub) || !prepareTerm(sub).in(string(b)) {
					t.Fatalf("missed %q in %q", sub, b)
				}
			}
		}
	}
}

// The eight-byte reads stay inside the text: a term ending at the last
// byte of a text whose length is an allocation size class, so the text
// ends where its memory does.
func TestFoldTextEnd(t *testing.T) {
	for _, size := range []int{8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 256, 512, 1024, 4096, 8192, 32768} {
		for _, sub := range []string{"Zq", "zQ-", "qz1q", "-q", "zzzzzzzq"} {
			if len(sub) > size {
				continue
			}
			s := strings.Repeat("z", size-len(sub)) + strings.ToUpper(sub)
			if !containsFold(s, sub) || !prepareTerm(sub).in(s) {
				t.Fatalf("missed %q at the end of %d bytes", sub, size)
			}
		}
	}
}

func FuzzContainsFold(f *testing.F) {
	for _, c := range [][2]string{
		{"İstanbul", "istanbul"}, {"5 K", "5 k"}, {"Ⱥ", "ⱥ"}, {"\xff", "�"},
		{strings.Repeat("-", 100) + "A-b", "a-B"}, {strings.Repeat("a", 300) + "e", "aaaaE"},
		// The class scan's (#316).
		{"CAFÉ au lait", "café"}, {"ОШИБКА", "ошибка"}, {"エラー発生", "エラー"}, {"İstanbul timeout", "timeout"},
		{strings.Repeat("Xêê", 16) + "zxİİêê", "xiiêê"}, {"\xffé\xffê", "�ê"}, {"ǅǇǆ", "ǆǆ"},
	} {
		f.Add(c[0], c[1])
	}
	f.Fuzz(func(t *testing.T, s, sub string) { checkFold(t, s, sub) })
}

// thueMorse is m symbols, hi where the Thue-Morse bit is 1 and lo else.
// Such a block hashes like a run of the middle symbol under any
// polynomial hash with an odd base mod 2^32, the input that made a
// Rabin-Karp fallback quadratic (#315 review).
func thueMorse(m int, lo, hi string) string {
	var sb strings.Builder
	for i := range m {
		if bits.OnesCount(uint(i))%2 == 1 {
			sb.WriteString(hi)
		} else {
			sb.WriteString(lo)
		}
	}
	return sb.String()
}

type foldCase struct{ name, s, sub string }

// foldWorstCases are inputs that make a naive search, or a hashed one,
// quadratic: every position a candidate that fails late.
func foldWorstCases() []foldCase {
	am, aa, ee := strings.Repeat("m", 32768), strings.Repeat("a", 32768), strings.Repeat("é", 16384)
	var cs []foldCase
	// 32,000 bytes and 16,000 runes are near the 32KiB frame limit.
	for _, n := range []int{64, 1024, 16384, 32000} {
		mid := []byte(strings.Repeat("a", n))
		mid[n/2] = 'e'
		cs = append(cs,
			foldCase{fmt.Sprintf("thue-morse-ascii/%d", n), am, strings.Repeat("m", max(0, n-257)) + thueMorse(min(256, n-1), "l", "n") + "m"},
			foldCase{fmt.Sprintf("a-e-a/%d", n), aa, string(mid)},
			foldCase{fmt.Sprintf("periodic/%d", n), strings.Repeat("ab", 16384), strings.Repeat("ab", n/2) + "c"},
			foldCase{fmt.Sprintf("guard-i/%d", n), "İ" + strings.Repeat("m", 32766), strings.Repeat("m", n-1) + "i"},
		)
	}
	for _, k := range []int{64, 1024, 8192, 16000} {
		cs = append(cs,
			foldCase{fmt.Sprintf("thue-morse-runes/%d", k), ee, strings.Repeat("é", max(0, k-256)) + thueMorse(min(256, k), "è", "ê")},
			foldCase{fmt.Sprintf("a-é-a/%d", k), aa, strings.Repeat("a", k/2) + "é" + strings.Repeat("a", k/2)},
			foldCase{fmt.Sprintf("periodic-runes/%d", k), strings.Repeat("éa", 10922), strings.Repeat("éa", k/2) + "ê"},
		)
	}
	// The class scan's (#316): candidates at every position that fail
	// late, mixed-width prefixes the fallback backs off over, and the
	// costliest runes for KMP once the budget runs out (dense invalid
	// bytes, and Latin Extended-B, where unicode.ToLower's search is
	// slow; from the plan review).
	for _, k := range []int{64, 1024, 8192} {
		cs = append(cs,
			foldCase{fmt.Sprintf("class-run/%d", k), strings.Repeat("é", 16384), strings.Repeat("É", k-1) + "x"},
			foldCase{fmt.Sprintf("cyrillic-periodic/%d", k), strings.Repeat("шa", 10922), strings.Repeat("ШA", k/2) + "щ"},
			foldCase{fmt.Sprintf("mixed-prefix/%d", k), strings.Repeat("ié", 10922), strings.Repeat("ié", k/2) + "iè"},
			foldCase{fmt.Sprintf("guard-k/%d", k), "K" + strings.Repeat("m", 32765), strings.Repeat("m", k-1) + "k"},
		)
	}
	cs = append(cs,
		foldCase{"ik-prefix-dense-é", strings.Repeat("é", 16384), strings.Repeat("ik", 200) + strings.Repeat("é", 50) + "x"},
		foldCase{"İ-prefix-iké", strings.Repeat("iké", 6553), strings.Repeat("İ", 300) + "éx"},
		foldCase{"fffd-prefix", strings.Repeat("\xffé", 10922), strings.Repeat("�é", 400) + "x"},
		foldCase{"fffd-dense", strings.Repeat("\xffé", 10922), strings.Repeat("�é", 8) + "�ê"},
		foldCase{"cyrillic-lead", strings.Repeat("Шш", 8192), strings.Repeat("шш", 1000) + "щ"},
		foldCase{"latin-ext-b", strings.Repeat("ǅǇǆ", 5461), "ǆǆǆx"},
		foldCase{"kelvin-run", strings.Repeat("Ka", 10922), strings.Repeat("ka", 4000) + "kb"},
		foldCase{"café-french", strings.Repeat("caféÉ ", 4681), "cafée"},
	)
	return cs
}

// Every worst case is linear: well under the 17-600ms a 32KB field the
// rune loop took on them (0.1-0.4ms measured, #315). The bound is loose
// so a slow or busy machine, or -race, does not fail it; the best of
// three runs is taken.
func TestFoldWorstCasesLinear(t *testing.T) {
	const bound = 25 * time.Millisecond
	for _, c := range foldWorstCases() {
		q := prepareTerm(c.sub)
		for _, impl := range []struct {
			name string
			f    func() bool
		}{{"containsFold", func() bool { return containsFold(c.s, c.sub) }}, {"Search", func() bool { return q.in(c.s) }}} {
			best := time.Hour
			for range 3 {
				t0 := time.Now()
				if impl.f() {
					t.Fatalf("%s %s: matched", c.name, impl.name)
				}
				best = min(best, time.Since(t0))
			}
			if best > bound {
				t.Errorf("%s %s: %v a call, want under %v", c.name, impl.name, best, bound)
			}
		}
	}
}

// A prepared Search answers as MatchSearch does, and is safe to share:
// two goroutines on a term whose byte scan gives up build its KMP table
// while both match.
func TestSearchMatchesMatchSearch(t *testing.T) {
	evs := []ingest.Event{
		{Message: "GET /users/42 returned 500", Rest: `{"msg":"GET /users/42 returned 500"}`},
		{Message: "İstanbul timeout", Rest: `{"m":"x"}`},
		{Message: "café au lait", Rest: "{}"},
		{Message: "", Rest: ""},
	}
	for _, term := range []string{"returned 500", "  RETURNED  ", "timeout", "Café", "users/42", "", "zzz"} {
		q := PrepareSearch(term)
		for _, ev := range evs {
			if got, want := q.Match(ev), MatchSearch(term, ev); got != want {
				t.Errorf("Search(%q).Match(%q) = %v, MatchSearch %v", term, ev.Message, got, want)
			}
		}
	}
	tm := strings.Repeat("m", 32768)
	term := strings.Repeat("m", 1024-257) + thueMorse(256, "l", "n") + "m"
	match := tm[:4096] + term + tm[:4096]
	q := prepareTerm(term)
	var wg sync.WaitGroup
	for g := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				if q.in(tm) {
					t.Errorf("goroutine %d: matched", g)
				}
				if !q.in(match) {
					t.Errorf("goroutine %d: missed", g)
				}
			}
		}()
	}
	wg.Wait()
}

// Matching an ordinary event allocates nothing, for terms up to the
// stack tables' size, ASCII or not.
func TestFoldAllocatesNothing(t *testing.T) {
	text := strings.Repeat("hello world ", 100)
	big := "İ" + strings.Repeat("lorem ipsum dolor sit amet ", 1200)
	ev := ingest.Event{Message: text, Rest: big}
	for _, sub := range []string{"needle", "café", "café au lait with milk", "café au lait with milk and sugar please", "timeout", "ʼn"} {
		q := PrepareSearch(sub)
		allocs := testing.AllocsPerRun(20, func() {
			containsFold(text, sub)
			containsFold(big, sub)
			MatchSearch(sub, ev)
			q.Match(ev)
		})
		if allocs != 0 {
			t.Errorf("%q: %v allocations, want 0", sub, allocs)
		}
	}
}

func BenchmarkContainsFold(b *testing.B) {
	r := rand.New(rand.NewPCG(142, 315))
	letters := func(n int) string {
		buf := make([]byte, n)
		for i := range buf {
			if i%7 == 6 {
				buf[i] = ' '
				continue
			}
			buf[i] = byte('a' + r.IntN(26))
		}
		return string(buf)
	}
	var cs []foldCase
	for _, size := range []int{1024, 4096, 32768} {
		s := letters(size)
		for _, sub := range []string{"needle142", "needle", "ERROR", "timeout", "café"} {
			cs = append(cs, foldCase{fmt.Sprintf("%d/%s", size, sub), s, sub})
		}
	}
	tr := strings.Repeat("Türkçe metin İçinde arama yapılıyor ", 900)
	cs = append(cs, foldCase{"turkish/timeout", tr, "timeout"})
	cs = append(cs, foldWorstCases()...)
	for _, c := range cs {
		q := prepareTerm(c.sub)
		b.Run(c.name+"/containsFold", func(b *testing.B) {
			b.SetBytes(int64(len(c.s)))
			for range b.N {
				containsFold(c.s, c.sub)
			}
		})
		b.Run(c.name+"/Search", func(b *testing.B) {
			b.SetBytes(int64(len(c.s)))
			for range b.N {
				q.in(c.s)
			}
		})
	}
}

// A term with more runes than the field has bytes cannot match, and is
// turned down before it is prepared: no time in the term's length and no
// allocation, however long the term (#315 review B1).
func TestFoldLongTermShortField(t *testing.T) {
	terms := []string{
		strings.Repeat("é", 16000), strings.Repeat("é", 1000), strings.Repeat("é", 65),
		strings.Repeat("a", 32000), "café au lait with milk and sugar please",
	}
	for _, s := range []string{"api", "", "service-11b"} {
		for _, sub := range terms {
			if containsFold(s, sub) {
				t.Fatalf("%d-byte term matched %q", len(sub), s)
			}
			if a := testing.AllocsPerRun(20, func() { containsFold(s, sub) }); a != 0 {
				t.Errorf("%d-byte term on %q: %v allocations, want 0", len(sub), s, a)
			}
			best := time.Hour
			for range 5 {
				t0 := time.Now()
				for range 100 {
					containsFold(s, sub)
				}
				best = min(best, time.Since(t0)/100)
			}
			// About 10ns measured; the bound leaves room for -race and a
			// busy machine, and is far under the term's length.
			if best > 5*time.Microsecond {
				t.Errorf("%d-byte term on %q: %v a call, want under 5µs", len(sub), s, best)
			}
		}
	}
	// The early return counts runes, not bytes: a term with as many runes
	// as the field has bytes, longer in bytes, is still searched.
	checkFold(t, "ab", "ÀB")
	checkFold(t, "ȺȺ", "ⱥⱥ")
	checkFold(t, "x", "\xff\xff")
}

// The byte scan can hand KMP a start inside a multi-byte rune. KMP
// decodes the leading continuation bytes as U+FFFD, which no ASCII term
// rune equals, and resynchronises at the next rune: every start offset
// of a mixed text answers as the rune loop does from there.
func TestFoldKMPStartsMidRune(t *testing.T) {
	s := strings.Repeat("aé", 200) + "aaaae" + "ꙮ€" + "Kx"
	for _, sub := range []string{"AAAAE", "ae", "éa", "kx", "�a"} {
		var pbuf [foldBuf]rune
		var fbuf [foldBuf]int32
		pat := lowerRunes(pbuf[:0], sub)
		fail := kmpTable(fbuf[:0], pat)
		for p := 0; p < len(s); p++ {
			if got, want := kmpFold(s[p:], pat, fail), runeLoopContainsFold(s[p:], sub); got != want {
				t.Fatalf("%q from byte %d: %v, want %v", sub, p, got, want)
			}
		}
	}
	checkFold(t, strings.Repeat("aé", 200)+"aaaae", "AAAAE")
}
