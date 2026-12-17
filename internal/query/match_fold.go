package query

import (
	"math/bits"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The live tail matches every event against every client's filter, so
// its case-insensitive comparisons must not allocate (#142) and must be
// cheap per byte (#315). Each one gives the same answer as comparing
// strings.ToLower of both sides: strings.ToLower maps each rune with
// unicode.ToLower, invalid bytes become U+FFFD both ways, and UTF-8 is
// self-synchronising, so a match in the lowered strings is a match of
// whole runes, rune for rune.
//
// containsFold has two paths (#315):
//
//   - An ASCII term is found by a scan over bytes: strings.IndexByte on a
//     rare byte of the term while candidates stay rare, else eight start
//     positions at a time on two bytes of the term. Each candidate is
//     verified byte by byte, folding ASCII case. The only non-ASCII
//     runes whose unicode.ToLower is ASCII are U+0130 (İ, to i) and
//     U+212A (the Kelvin sign, to k), so a term holding i or k is matched
//     rune by rune on a text holding either; on any other text, bytes of
//     0x80 and up never fold to ASCII and the byte scan is exact.
//   - Anything else, and the ASCII scan once candidates keep failing (its
//     bytes compared in failed verifies pass a budget, as strings.Index
//     does), runs Knuth-Morris-Pratt over the lowered runes of the text
//     and the term: linear in both, with no hash to collide.
//
// So one search costs at most a constant per byte of the text plus one
// per byte of the term, whatever the input. A term with more runes than
// the text has bytes cannot match (each rune of the term pairs with at
// least one byte of the text), and containsFold returns false before
// preparing it, so a field filter's long term on a short field costs
// only the field's length (#315 review). Above that, containsFold
// prepares the term on each call; a prepared Search pays it once.
//
// A prepared Search also scans bytes for the terms containsFold sends to
// KMP: a non-ASCII term, and an i or k term on a text holding İ or the
// Kelvin sign (#316, match_fold_class.go).

// foldBuf is the size of the term the KMP tables are kept on the stack
// for; longer terms allocate them, on every call of containsFold.
const foldBuf = 64

// containsFold reports whether sub is in s, ignoring case.
func containsFold(s, sub string) bool {
	if sub == "" {
		return true
	}
	if len(sub) > len(s) && !fitsRunes(sub, len(s)) {
		return false
	}
	if isASCII(sub) {
		if t := newASCIITerm(sub); !t.needsRunes(s) {
			found, from := t.scan(s)
			if from < 0 {
				return found
			}
			s = s[from:]
		}
	}
	var pbuf [foldBuf]rune
	var fbuf [foldBuf]int32
	pat := lowerRunes(pbuf[:0], sub)
	return kmpFold(s, pat, kmpTable(fbuf[:0], pat))
}

// fitsRunes reports whether sub has at most n runes, reading no more of
// it than that takes.
func fitsRunes(sub string, n int) bool {
	for i := 0; i < len(sub); n-- {
		if n == 0 {
			return false
		}
		if sub[i] < utf8.RuneSelf {
			i++
		} else {
			_, w := utf8.DecodeRuneInString(sub[i:])
			i += w
		}
	}
	return true
}

// asciiTerm is an ASCII term prepared for the byte scan: whether it has
// a letter, and an i or a k, and the two bytes the scan looks for.
type asciiTerm struct {
	sub              string
	hasLetter, hasIK bool
	// a is the offset of the term's rarest byte, b of another one.
	a, b                 int
	orA, patA, orB, patB uint64
}

const (
	lsb8 = 0x0101010101010101
	msb8 = 0x8080808080808080
)

func newASCIITerm(sub string) asciiTerm {
	t := asciiTerm{sub: sub}
	for i := 0; i < len(sub); i++ {
		c := sub[i]
		if isLetterASCII(c) {
			t.hasLetter = true
			if l := c | 0x20; l == 'i' || l == 'k' {
				t.hasIK = true
			}
		}
		if byteRank[c] < byteRank[sub[t.a]] {
			t.a = i
		}
	}
	t.b = len(sub) - 1
	if t.b == t.a {
		t.b = 0
	}
	t.orA, t.patA = anchorMask(sub[t.a])
	t.orB, t.patB = anchorMask(sub[t.b])
	return t
}

// anchorMask is what a word of text is ORed with and compared to for c:
// a letter matches either case.
func anchorMask(c byte) (or, pat uint64) {
	if isLetterASCII(c) {
		return 0x2020202020202020, uint64(c|0x20) * lsb8
	}
	return 0, uint64(c) * lsb8
}

// needsRunes reports whether the byte scan cannot answer for s: the term
// has an i or a k and s holds İ or the Kelvin sign.
func (t *asciiTerm) needsRunes(s string) bool {
	return t.hasIK && (strings.Contains(s, "İ") || strings.Contains(s, "K"))
}

// scan looks for the term in s, for which needsRunes must be false.
// When from is 0 or more the scan gave up, as candidates kept failing,
// and the answer is the KMP search of s[from:]. byteScan.find is the
// same loop for the class scan; this one is kept apart so its verify is
// inlined (#316 measured about 3% on letters-only terms). Only the class
// scan stops a verify where the budget runs out, on purpose: an ASCII
// verify is cheap, and runs at most about 30% over the budget.
func (t *asciiTerm) scan(s string) (found bool, from int) {
	sub := t.sub
	n := len(sub)
	if n > len(s) {
		// A match covers at least n bytes of s.
		return false, -1
	}
	if !t.hasLetter {
		// No byte of the term has another case.
		return strings.Contains(s, sub), -1
	}
	last := len(s) - n // the last start position
	spent := 0         // bytes compared in failed verifies
	// verify reports whether the term starts at p, and whether the
	// failed verifies have used up their budget.
	verify := func(p int) (ok, over bool) {
		k := 0
		for k < n && lowerASCII(s[p+k]) == lowerASCII(sub[k]) {
			k++
		}
		if k == n {
			return true, false
		}
		spent += k + 1
		return false, spent > 64+p/4
	}
	i := 0
	if c := sub[t.a]; !isLetterASCII(c) {
		// strings.IndexByte on the rare byte while it stays rare.
		for cands := 0; i <= last; {
			j := strings.IndexByte(s[i+t.a:last+t.a+1], c)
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

// load64 reads s[i:i+8] little-endian: one load on amd64 and arm64, and
// right on big-endian machines too.
func load64(s string, i int) uint64 {
	t := s[i : i+8]
	return uint64(t[0]) | uint64(t[1])<<8 | uint64(t[2])<<16 | uint64(t[3])<<24 |
		uint64(t[4])<<32 | uint64(t[5])<<40 | uint64(t[6])<<48 | uint64(t[7])<<56
}

// byteRank orders bytes by how common they are in log lines, rarest
// first: the byte scan looks for the term's rarest byte.
var byteRank = func() (r [256]uint8) {
	for c := 0; c < 256; c++ {
		b := byte(c)
		switch {
		case isLetterASCII(b) && strings.IndexByte("etaoinsrhl", b|0x20) >= 0:
			r[c] = 3
		case isLetterASCII(b):
			r[c] = 2
		case b == ' ' || b == '"' || b == ':' || b == ',':
			r[c] = 4
		case '0' <= b && b <= '9':
			r[c] = 1
		}
	}
	return r
}()

func isLetterASCII(c byte) bool { return 'a' <= c|0x20 && c|0x20 <= 'z' }

// lowerRune is unicode.ToLower, with a fast path for ASCII.
func lowerRune(r rune) rune {
	if r < utf8.RuneSelf {
		return rune(lowerASCII(byte(r)))
	}
	return unicode.ToLower(r)
}

// nextRune decodes the rune at the start of s, as
// utf8.DecodeRuneInString does, with a fast path for ASCII.
func nextRune(s string) (rune, int) {
	if c := s[0]; c < utf8.RuneSelf {
		return rune(c), 1
	}
	return utf8.DecodeRuneInString(s)
}

// lowerRunes appends the lowered runes of sub to dst. Invalid bytes are
// U+FFFD, one a byte, as prefixFold decodes them.
func lowerRunes(dst []rune, sub string) []rune {
	for j := 0; j < len(sub); {
		r, w := nextRune(sub[j:])
		dst = append(dst, lowerRune(r))
		j += w
	}
	return dst
}

// kmpTable appends pat's KMP failure table to dst: for each prefix, the
// length of its longest proper border.
func kmpTable(dst []int32, pat []rune) []int32 {
	if len(pat) == 0 {
		return dst
	}
	dst = append(dst, 0)
	for i, k := 1, int32(0); i < len(pat); i++ {
		for k > 0 && pat[i] != pat[k] {
			k = dst[k-1]
		}
		if pat[i] == pat[k] {
			k++
		}
		dst = append(dst, k)
	}
	return dst
}

// kmpFold reports whether the lowered runes pat, with failure table
// fail, are in s, ignoring case: Knuth-Morris-Pratt over the lowered
// runes of s. A rune of the term matches a rune of s when their
// lowercases are equal, as in prefixFold, which pairs runes one to one;
// that is an equivalence, so the failure table holds. Each rune of s is
// decoded once and compared at most twice, amortised.
func kmpFold(s string, pat []rune, fail []int32) bool {
	n := int32(len(pat))
	if n == 0 {
		return true
	}
	for i, k := 0, int32(0); i < len(s); {
		// nextRune and lowerRune, by hand: neither is inlined.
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
		for k > 0 && c != pat[k] {
			k = fail[k-1]
		}
		if c == pat[k] {
			if k++; k == n {
				return true
			}
		}
	}
	return false
}

// hasPrefixFold reports whether s starts with prefix, ignoring case.
func hasPrefixFold(s, prefix string) bool {
	_, ok := prefixFold(s, prefix)
	return ok
}

// equalFold reports whether s and t are equal, ignoring case.
func equalFold(s, t string) bool {
	n, ok := prefixFold(s, t)
	return ok && n == len(s)
}

// prefixFold reports whether s starts with prefix, ignoring case, and
// how many bytes of s the prefix covered.
func prefixFold(s, prefix string) (int, bool) {
	i := 0
	for j := 0; j < len(prefix); {
		if i >= len(s) {
			return 0, false
		}
		a, wa := utf8.DecodeRuneInString(s[i:])
		b, wb := utf8.DecodeRuneInString(prefix[j:])
		if a != b && unicode.ToLower(a) != unicode.ToLower(b) {
			return 0, false
		}
		i += wa
		j += wb
	}
	return i, true
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func lowerASCII(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}
