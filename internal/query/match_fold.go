package query

import (
	"unicode"
	"unicode/utf8"
)

// The live tail matches every event against every client's filter, so
// its case-insensitive comparisons must not allocate (#142). Each one
// compares rune by rune with unicode.ToLower, which gives the same
// answer as comparing strings.ToLower of both sides: strings.ToLower
// maps each rune with unicode.ToLower, invalid bytes become U+FFFD both
// ways, and UTF-8 is self-synchronising, so a match in the lowered
// strings is a match of whole runes.

// containsFold reports whether sub is in s, ignoring case.
func containsFold(s, sub string) bool {
	if sub == "" {
		return true
	}
	if isASCII(s) && isASCII(sub) {
		n := len(sub)
		first := lowerASCII(sub[0])
		for i := 0; i+n <= len(s); i++ {
			if lowerASCII(s[i]) == first && equalASCIIFold(s[i:i+n], sub) {
				return true
			}
		}
		return false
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

func equalASCIIFold(s, t string) bool {
	for i := 0; i < len(s); i++ {
		if lowerASCII(s[i]) != lowerASCII(t[i]) {
			return false
		}
	}
	return true
}
