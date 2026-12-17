package query

import (
	"math/bits"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// A prepared term with a non-ASCII character, or with an i or a k when
// the text holds U+0130 or U+212A, is found by a scan over bytes too
// (#316), as an ASCII term is (#315).
//
// A rune of the term matches the runes whose unicode.ToLower is its
// lowercase: its class. When every rune of a class is encoded in the
// same number of bytes, as for é (é, É: two bytes each) or ш (ш, Ш), a
// run of such classes covers a fixed number of bytes of the text, and
// each of those bytes is one of a few values: the bits its encodings
// share are fixed and the rest are free, like the case bit of an ASCII
// letter. A class whose runes differ in length (i with İ, k with the
// Kelvin sign, ß with ẞ, U+FFFD with every invalid byte) ends a run.
//
// The scan looks for two bytes of the best run with their masks, eight
// start positions at a time, or for an exact byte with
// strings.IndexByte while it stays rare, and verifies each candidate
// rune by rune: forward from the run's start for the run and the runes
// after it, and backward (utf8.DecodeLastRuneInString) for the runes
// before it. Every match passes the byte test, since each of its runes
// is in its class; the verify decides. UTF-8 is self-synchronising: a
// byte below 0x80 or a lead byte always starts a rune, decoding forward
// or backward from one gives the same runes, and a candidate that starts
// inside a rune decodes as U+FFFD, which no run holds, so it fails.
//
// A term whose every rune is the only one with its lowercase (エラー)
// is matched exactly with strings.Contains: a match in the lowered text
// is a match of the same bytes.
//
// As for ASCII terms, failed verifies have a budget; past it, the rest
// of the text is searched with KMP, from a rune start no later than the
// earliest match not yet ruled out. A term with no run at all (only i,
// k and the like) runs KMP directly.

// lowerPreimages maps each rune to the other runes unicode.ToLower maps
// to it. unicode.ToLower changes only runes in unicode.CaseRanges.
var lowerPreimages = sync.OnceValue(func() map[rune][]rune {
	m := map[rune][]rune{}
	for _, cr := range unicode.CaseRanges {
		for r := rune(cr.Lo); r <= rune(cr.Hi); r++ {
			if l := unicode.ToLower(r); l != r {
				m[l] = append(m[l], r)
			}
		}
	}
	return m
})

// foldClass returns the runes whose lowercase is p, or ok false when
// they include U+FFFD, which every invalid byte of a text decodes to.
func foldClass(p rune) (class []rune, ok bool) {
	if p == utf8.RuneError {
		return nil, false
	}
	if unicode.ToLower(p) == p {
		class = append(class, p)
	}
	return append(class, lowerPreimages()[p]...), true
}

// foldTerm is a term prepared for the class scan.
type foldTerm struct {
	// pat and fail are the term's lowered runes and KMP table.
	pat  []rune
	fail []int32
	// exact is the term, when it is matched with strings.Contains.
	exact string
	// run reports whether the term has a run; the scan finds the run's
	// start, which needs at least minPre bytes before it and minSuf after
	// it, and at most maxPre before it.
	run                    bool
	runStart, runLen       int
	minPre, maxPre, minSuf int
	scan                   byteScan
}

// classByte is one byte of a run: its offset in the run, the rune of
// the term it belongs to, and its free bits and value.
type classByte struct {
	off, rune  int
	free, bits byte
}

func newFoldTerm(term string, pat []rune, fail []int32) *foldTerm {
	t := &foldTerm{pat: pat, fail: fail}
	exact := utf8.ValidString(term)
	// runeBytes[j] is pat[j]'s class's bytes when its runes all have the
	// same length, else nil; maxW[j] the longest encoding in the class.
	runeBytes := make([][]classByte, len(pat))
	maxW := make([]int, len(pat))
	for j, p := range pat {
		class, ok := foldClass(p)
		if !ok {
			exact = false
			maxW[j] = utf8.UTFMax
			continue
		}
		// unicode.ToLower is idempotent (TestFoldClassPreimages), so p, a
		// lowercase, is class[0].
		if len(class) > 1 {
			exact = false
		}
		w := utf8.RuneLen(p)
		and := [utf8.UTFMax]byte{0xff, 0xff, 0xff, 0xff}
		var or [utf8.UTFMax]byte
		for _, r := range class {
			var buf [utf8.UTFMax]byte
			n := utf8.EncodeRune(buf[:], r)
			maxW[j] = max(maxW[j], n)
			if n != w {
				w = 0
			}
			for k := range buf {
				and[k] &= buf[k]
				or[k] |= buf[k]
			}
		}
		for k := 0; k < w; k++ {
			runeBytes[j] = append(runeBytes[j], classByte{rune: j, free: and[k] ^ or[k], bits: or[k]})
		}
	}
	if exact {
		t.exact = term
		return t
	}
	// Pick the run holding the best byte for the word scan, the longer
	// on a tie.
	bestRank, bestStart, bestEnd := 1<<30, -1, -1
	var best []classByte
	for j := 0; j < len(pat); {
		if runeBytes[j] == nil {
			j++
			continue
		}
		var run []classByte
		rank := 1 << 30
		end := j
		for ; end < len(pat) && runeBytes[end] != nil; end++ {
			for _, cb := range runeBytes[end] {
				cb.off = len(run)
				run = append(run, cb)
				rank = min(rank, scanRank(cb))
			}
		}
		if rank < bestRank || rank == bestRank && len(run) > len(best) {
			bestRank, bestStart, bestEnd, best = rank, j, end, run
		}
		j = end
	}
	if bestStart < 0 {
		return t
	}
	t.run = true
	t.runStart, t.runLen = bestStart, len(best)
	for j := 0; j < bestStart; j++ {
		t.minPre++
		t.maxPre += maxW[j]
	}
	t.minSuf = len(pat) - bestEnd
	// The word scan's two bytes: the best one, then the best one of
	// another rune, the farthest on a tie.
	ia := 0
	for i, cb := range best {
		if scanRank(cb) < scanRank(best[ia]) {
			ia = i
		}
	}
	ib := -1
	for pass := 0; pass < 2 && ib < 0; pass++ {
		for i, cb := range best {
			if i == ia || pass == 0 && cb.rune == best[ia].rune {
				continue
			}
			if ib < 0 || scanRank(cb) < scanRank(best[ib]) ||
				scanRank(cb) == scanRank(best[ib]) && abs(i-ia) > abs(ib-ia) {
				ib = i
			}
		}
	}
	if ib < 0 {
		ib = ia
	}
	a, b := best[ia], best[ib]
	t.scan = byteScan{ix: -1, a: a.off, b: b.off,
		orA: uint64(a.free) * lsb8, patA: uint64(a.bits) * lsb8,
		orB: uint64(b.free) * lsb8, patB: uint64(b.bits) * lsb8}
	// strings.IndexByte's byte: an exact byte, by rarity in mostly ASCII
	// logs.
	for i, cb := range best {
		if cb.free == 0 && (t.scan.ix < 0 || indexRank(cb) < indexRank(best[t.scan.ix])) {
			t.scan.ix, t.scan.ixByte = i, cb.bits
		}
	}
	return t
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

// scanRank orders a run's bytes for the word scan, most selective
// first: continuation bytes, then ASCII by byteRank, then lead bytes,
// which repeat across a script.
func scanRank(cb classByte) int {
	switch {
	case cb.bits < utf8.RuneSelf:
		return 1 + int(byteRank[cb.bits])
	case cb.bits < 0xc0 && cb.free == 0:
		return 0
	case cb.bits < 0xc0:
		return 1
	case cb.free == 0:
		return 4
	}
	return 5
}

// indexRank orders exact bytes for strings.IndexByte: in mostly ASCII
// logs any byte of 0x80 and up is rare.
func indexRank(cb classByte) int {
	if cb.bits >= utf8.RuneSelf {
		return 0
	}
	return 1 + int(byteRank[cb.bits])
}

// in reports whether the term is in s.
func (t *foldTerm) in(s string) bool {
	switch {
	case t.exact != "":
		return strings.Contains(s, t.exact)
	case !t.run:
		return kmpFold(s, t.pat, t.fail)
	}
	found, from, _ := t.classScan(s)
	if from < 0 {
		return found
	}
	return kmpFold(s[t.restart(s, from):], t.pat, t.fail)
}

// classScan runs the class scan with the budget. It returns whether the
// term was found, or from >= 0 where it gave up instead, and spent: the
// runes compared in failed verifies, plus one for each.
func (t *foldTerm) classScan(s string) (found bool, from, spent int) {
	last := len(s) - t.runLen - t.minSuf
	found, from = t.scan.find(s, t.minPre, last, func(p int) (ok, over bool) {
		// A verify stops where the budget would run out, so one long
		// failed verify costs no more than the budget either.
		ok, n := t.verify(s, p, 64+p/4-spent)
		if ok {
			return true, false
		}
		spent += n + 1
		return false, spent > 64+p/4
	})
	return found, from, spent
}

// restart returns where KMP takes over once the class scan gave up at
// from. Matches whose run starts before from are ruled out; one whose
// run starts at from starts at most maxPre bytes before it.
func (t *foldTerm) restart(s string, from int) int {
	return runeStartAtOrBefore(s, max(0, from-t.maxPre))
}

// runeStartAtOrBefore returns the last byte at or before i that starts
// a rune: one that is not a continuation byte, or 0. A stray
// continuation byte is a rune of its own too, but stepping past it is
// safe.
func runeStartAtOrBefore(s string, i int) int {
	for i > 0 && i < len(s) && !utf8.RuneStart(s[i]) {
		i--
	}
	return i
}

// verify reports whether the term's run starts at p, and how many runes
// it compared. It compares lowered runes as kmpFold does, and gives up
// (false) once it has compared limit runes.
func (t *foldTerm) verify(s string, p, limit int) (bool, int) {
	i, n := p, 0
	for j := t.runStart; j < len(t.pat); j++ {
		if i >= len(s) || n >= limit {
			return false, n
		}
		c := rune(s[i])
		if c < utf8.RuneSelf {
			i++
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
		} else {
			r, w := utf8.DecodeRuneInString(s[i:])
			i += w
			c = unicode.ToLower(r)
		}
		n++
		if c != t.pat[j] {
			return false, n
		}
	}
	i = p
	for j := t.runStart - 1; j >= 0; j-- {
		if i == 0 || n >= limit {
			return false, n
		}
		c := rune(s[i-1])
		if c < utf8.RuneSelf {
			i--
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
		} else {
			r, w := utf8.DecodeLastRuneInString(s[:i])
			i -= w
			c = unicode.ToLower(r)
		}
		n++
		if c != t.pat[j] {
			return false, n
		}
	}
	return true, n
}

// byteScan finds the start positions of a run of bytes where two bytes,
// at offsets a and b, match their masks: a byte x matches when x|or is
// pat. When the run has a byte with no free bits, at offset ix, the scan
// uses strings.IndexByte on it while it stays rare.
type byteScan struct {
	ix                   int
	ixByte               byte
	a, b                 int
	orA, patA, orB, patB uint64
}

// find calls verify on the candidate start positions from i to last, in
// order, until one matches (found) or verify reports that failed
// verifies used up their budget (from, the position it gave up at).
// from is -1 when the scan answered.
//
// This is asciiTerm.scan's loop, with verify passed in. The ASCII term
// keeps its own copy so its verify is inlined; a change to the budget or
// to the switch from strings.IndexByte belongs in both. Stopping a verify
// where the budget runs out (classScan) is class-only on purpose: an
// ASCII verify is cheap, and runs at most about 30% over the budget.
func (t *byteScan) find(s string, i, last int, verify func(p int) (ok, over bool)) (found bool, from int) {
	if t.ix >= 0 {
		// strings.IndexByte on the exact byte while it stays rare.
		c := t.ixByte
		for cands := 0; i <= last; {
			j := strings.IndexByte(s[i+t.ix:last+t.ix+1], c)
			if j < 0 {
				return false, -1
			}
			p := i + j
			ok, over := verify(p)
			if ok {
				return true, -1
			}
			if over {
				return false, p
			}
			i = p + 1
			if cands++; cands > 8 && cands*64 > i {
				break
			}
		}
	}
	// Eight start positions at a time: a zero byte in both words marks a
	// candidate. The test has false positives (a borrow can mark the byte
	// above a zero), never false negatives, and every candidate is
	// verified.
	for ; i+7 <= last; i += 8 {
		xa := (load64(s, i+t.a) | t.orA) ^ t.patA
		xb := (load64(s, i+t.b) | t.orB) ^ t.patB
		for m := ((xa - lsb8) &^ xa) & ((xb - lsb8) &^ xb) & msb8; m != 0; m &= m - 1 {
			p := i + bits.TrailingZeros64(m)/8
			ok, over := verify(p)
			if ok {
				return true, -1
			}
			if over {
				return false, p
			}
		}
	}
	for ; i <= last; i++ {
		ok, over := verify(i)
		if ok {
			return true, -1
		}
		if over {
			return false, i
		}
	}
	return false, -1
}
