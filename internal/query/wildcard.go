package query

import (
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// Wildcard terms (#321). A wildcard word matches when some substring of
// the message or of the raw line matches its whole pattern, comparing
// lower cases rune by rune (unicode.ToLower, a simple case mapping): a
// character of the word matches a character with the same lower case,
// `?` any one character that is not whitespace (unicode.IsSpace), `*`
// any run of such characters, possibly empty, and `**` (two or more
// stars in a row) any run of characters at all, as in Datadog. Stars at
// either end add nothing to a substring match and are dropped.
//
// The live tail runs a Shift-And automaton over the text's runes, with
// one bit a position of the pattern, in ceil(positions/64) words (at
// most MaxSearchPositions positions): a constant amount of work a
// rune of text for a given pattern, with no backtracking and nothing
// allocated. A wildcard term's longest literal run is first looked for
// with the plain-term matcher, which rules out most events cheaply.
// SQL runs the same pattern as an RE2 regexp (searchPattern).

type wElemKind uint8

const (
	wLit   wElemKind = iota // a character, lowered
	wAny                    // ?
	wStar                   // *
	wDStar                  // **
)

type wElem struct {
	kind wElemKind
	r    rune
}

// parseWildcard returns word's pattern: escapes resolved, characters
// lowered, runs of stars made one (`**` when any run holds two or more
// stars in a row), and stars at either end dropped.
func parseWildcard(word string) []wElem {
	var out []wElem
	for i := 0; i < len(word); {
		c := word[i]
		switch {
		case c == '\\' && i+1 < len(word) && isWordEscape(word[i+1]):
			out = append(out, wElem{kind: wLit, r: rune(word[i+1])})
			i += 2
			continue
		case c == '?':
			out = append(out, wElem{kind: wAny})
			i++
			continue
		case c == '*':
			j := i
			for j < len(word) && word[j] == '*' {
				j++
			}
			kind := wStar
			if j-i > 1 {
				kind = wDStar
			}
			if n := len(out); n > 0 && (out[n-1].kind == wStar || out[n-1].kind == wDStar) {
				if kind == wDStar {
					out[n-1].kind = wDStar
				}
			} else {
				out = append(out, wElem{kind: kind})
			}
			i = j
			continue
		}
		r, w := nextRune(word[i:])
		out = append(out, wElem{kind: wLit, r: lowerRune(r)})
		i += w
	}
	for len(out) > 0 && (out[0].kind == wStar || out[0].kind == wDStar) {
		out = out[1:]
	}
	for len(out) > 0 && (out[len(out)-1].kind == wStar || out[len(out)-1].kind == wDStar) {
		out = out[:len(out)-1]
	}
	return out
}

// WildcardPositions returns the positions of wildcard word's pattern.
func WildcardPositions(word string) int { return len(parseWildcard(word)) }

// maxWords is the automaton's state, in 64-bit words, at the cap.
const maxWords = (MaxSearchPositions + 63) / 64

// wildMatcher is a prepared wildcard pattern.
type wildMatcher struct {
	m, k int
	// ascii holds, for each lowered ASCII rune, the positions that are
	// that character, k words each, with the positions any non-space
	// character matches already set for non-space runes.
	ascii []uint64
	// runes are the pattern's lowered non-ASCII characters, sorted, and
	// masks their positions, k words each.
	runes []rune
	masks []uint64
	// nonSpace is the positions a non-space rune matches (`?`, `*`,
	// `**`), space those whitespace matches (`**`), and loop the
	// positions that repeat (`*`, `**`).
	nonSpace, space, loop []uint64
	// pre is the longest literal run, when it holds two bytes or more:
	// a necessary condition looked for first.
	pre *searchTerm
}

// newWildMatcher prepares the pattern of word, which must have between
// 1 and MaxSearchPositions positions.
func newWildMatcher(elems []wElem) *wildMatcher {
	m := len(elems)
	k := (m + 63) / 64
	w := &wildMatcher{m: m, k: k, ascii: make([]uint64, 128*k), nonSpace: make([]uint64, k), space: make([]uint64, k), loop: make([]uint64, k)}
	set := func(dst []uint64, i int) { dst[i/64] |= 1 << (i % 64) }
	var runeSet []rune
	for _, e := range elems {
		if e.kind == wLit && e.r >= utf8.RuneSelf {
			runeSet = append(runeSet, e.r)
		}
	}
	sort.Slice(runeSet, func(i, j int) bool { return runeSet[i] < runeSet[j] })
	for _, r := range runeSet {
		if n := len(w.runes); n == 0 || w.runes[n-1] != r {
			w.runes = append(w.runes, r)
		}
	}
	w.masks = make([]uint64, len(w.runes)*k)
	for i, e := range elems {
		switch e.kind {
		case wLit:
			if e.r < utf8.RuneSelf {
				set(w.ascii[int(e.r)*k:], i)
			} else {
				j := sort.Search(len(w.runes), func(j int) bool { return w.runes[j] >= e.r })
				set(w.masks[j*k:], i)
			}
		case wAny:
			set(w.nonSpace, i)
		case wStar:
			set(w.nonSpace, i)
			set(w.loop, i)
		case wDStar:
			set(w.nonSpace, i)
			set(w.space, i)
			set(w.loop, i)
		}
	}
	// Fold the non-space positions into the ASCII rows of non-space
	// characters and the space positions into whitespace's.
	for c := 0; c < 128; c++ {
		row := w.ascii[c*k : c*k+k]
		extra := w.nonSpace
		if isSpaceASCII(byte(c)) {
			extra = w.space
		}
		for j := range row {
			row[j] |= extra[j]
		}
	}
	// The longest literal run.
	var best, cur []rune
	for _, e := range elems {
		if e.kind == wLit {
			cur = append(cur, e.r)
			if len(cur) > len(best) {
				best = append(best[:0], cur...)
			}
			continue
		}
		cur = cur[:0]
	}
	if s := string(best); len(s) >= 2 {
		w.pre = prepareTerm(s)
	}
	return w
}

func isSpaceASCII(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\v', '\f', '\r':
		return true
	}
	return false
}

// in reports whether some substring of s matches the pattern.
func (w *wildMatcher) in(s string) bool {
	if w.pre != nil && !w.pre.in(s) {
		return false
	}
	if w.k == 1 {
		return w.in1(s)
	}
	return w.inK(s)
}

// row returns the mask of the rune r (not ASCII, lowered as lr).
func (w *wildMatcher) runeMask(lr rune) []uint64 {
	if len(w.runes) > 0 {
		j := sort.Search(len(w.runes), func(j int) bool { return w.runes[j] >= lr })
		if j < len(w.runes) && w.runes[j] == lr {
			return w.masks[j*w.k : j*w.k+w.k]
		}
	}
	return nil
}

func (w *wildMatcher) in1(s string) bool {
	top := uint64(1) << (w.m - 1)
	loop := w.loop[0]
	nonSpace, space := w.nonSpace[0], w.space[0]
	var d uint64
	for i := 0; i < len(s); {
		var b uint64
		if c := s[i]; c < utf8.RuneSelf {
			b = w.ascii[lowerASCII(c)]
			i++
		} else {
			r, size := utf8.DecodeRuneInString(s[i:])
			i += size
			lr := unicode.ToLower(r)
			if lr < utf8.RuneSelf {
				// U+0130 and U+212A lower to ASCII; neither is space.
				b = w.ascii[lr]
			} else {
				if m := w.runeMask(lr); m != nil {
					b = m[0]
				}
				if unicode.IsSpace(r) {
					b |= space
				} else {
					b |= nonSpace
				}
			}
		}
		d = (((d << 1) | 1) & b) | (d & b & loop)
		d |= (d << 1) & loop
		if d&top != 0 {
			return true
		}
	}
	return false
}

func (w *wildMatcher) inK(s string) bool {
	k := w.k
	topWord, topBit := (w.m-1)/64, uint64(1)<<((w.m-1)%64)
	var d, b [maxWords]uint64
	for i := 0; i < len(s); {
		var row []uint64
		extra := w.nonSpace
		if c := s[i]; c < utf8.RuneSelf {
			row, extra = w.ascii[int(lowerASCII(c))*k:int(lowerASCII(c))*k+k], nil
			i++
		} else {
			r, size := utf8.DecodeRuneInString(s[i:])
			i += size
			lr := unicode.ToLower(r)
			if lr < utf8.RuneSelf {
				row, extra = w.ascii[int(lr)*k:int(lr)*k+k], nil
			} else {
				row = w.runeMask(lr)
				if unicode.IsSpace(r) {
					extra = w.space
				}
			}
		}
		for j := 0; j < k; j++ {
			var v uint64
			if row != nil {
				v = row[j]
			}
			if extra != nil {
				v |= extra[j]
			}
			b[j] = v
		}
		// d = ((d << 1) | 1) & b | (d & b & loop), across words.
		carry := uint64(1)
		for j := 0; j < k; j++ {
			next := d[j] >> 63
			d[j] = (((d[j] << 1) | carry) & b[j]) | (d[j] & b[j] & w.loop[j])
			carry = next
		}
		// d |= (d << 1) & loop. Runs of stars are one position, so one
		// pass is enough.
		carry = 0
		for j := 0; j < k; j++ {
			next := d[j] >> 63
			d[j] |= ((d[j] << 1) | carry) & w.loop[j]
			carry = next
		}
		if d[topWord]&topBit != 0 {
			return true
		}
	}
	return false
}

// foldClasses maps a lowered rune to the other runes that lower to it,
// for the runes that have any (about 1,400), built once.
var foldClasses = func() func(rune) []rune {
	var m map[rune][]rune
	build := func() {
		m = map[rune][]rune{}
		for r := rune(0); r <= unicode.MaxRune; r++ {
			if r >= 0xD800 && r <= 0xDFFF {
				continue
			}
			if l := unicode.ToLower(r); l != r {
				m[l] = append(m[l], r)
			}
		}
	}
	var once sync.Once
	return func(l rune) []rune {
		once.Do(build)
		return m[l]
	}
}()

// nonSpaceClass is RE2's class of the runes unicode.IsSpace rejects.
const nonSpaceClass = `[^\s\v\x{85}\p{Z}]`

// writeRuneClass writes, as RE2, the runes whose lower case is lr.
func writeRuneClass(sb *strings.Builder, lr rune) {
	others := foldClasses(lr)
	if len(others) == 0 {
		writeQuotedRune(sb, lr)
		return
	}
	sb.WriteByte('[')
	writeClassRune(sb, lr)
	for _, r := range others {
		writeClassRune(sb, r)
	}
	sb.WriteByte(']')
}

func writeQuotedRune(sb *strings.Builder, r rune) {
	if r < utf8.RuneSelf && strings.IndexByte(`\.+*?()|[]{}^$`, byte(r)) >= 0 {
		sb.WriteByte('\\')
	}
	if r == 0 {
		sb.WriteString(`\x{0}`)
		return
	}
	sb.WriteRune(r)
}

func writeClassRune(sb *strings.Builder, r rune) {
	if r < utf8.RuneSelf && isLetterASCII(byte(r)) {
		sb.WriteByte(byte(r))
		return
	}
	sb.WriteString(`\x{`)
	sb.WriteString(strconv.FormatInt(int64(r), 16))
	sb.WriteByte('}')
}

// plainPattern writes text as an RE2 pattern a substring matches when
// its lower case, rune by rune, is text's.
func plainPattern(text string) string {
	var sb strings.Builder
	for j := 0; j < len(text); {
		r, w := nextRune(text[j:])
		writeRuneClass(&sb, lowerRune(r))
		j += w
	}
	return sb.String()
}

// wildPattern writes a wildcard pattern as RE2.
func wildPattern(elems []wElem) string {
	var sb strings.Builder
	for _, e := range elems {
		switch e.kind {
		case wLit:
			writeRuneClass(&sb, e.r)
		case wAny:
			sb.WriteString(nonSpaceClass)
		case wStar:
			sb.WriteString(nonSpaceClass + "*")
		case wDStar:
			sb.WriteString(`(?s:.)*`)
		}
	}
	return sb.String()
}
