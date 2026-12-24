package fieldpath

import (
	"unicode"
	"unicode/utf8"
)

// The characters of a bare search word. The search lexer
// (internal/query/parser) reads bare words with these rules, and
// QueryString writes a segment bare only when they read it back as one
// word, so the two can't drift apart.

// IsWordByte reports whether the ASCII byte c may be part of a bare
// search word: a letter, a digit or one of `_.-*?/+`.
func IsWordByte(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z':
		return true
	case c >= 'A' && c <= 'Z':
		return true
	case c >= '0' && c <= '9':
		return true
	}
	switch c {
	case '_', '.', '-', '*', '?', '/', '+':
		return true
	}
	return false
}

// IsASCIIAlnum reports whether c is an ASCII letter or digit, after
// which a combining mark or joiner may follow.
func IsASCIIAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// WordRune classifies a rune outside ASCII for bare words (#317).
type WordRune int

const (
	WordNone WordRune = iota
	// WordBase starts or continues a word: a letter, or a decimal digit
	// in any script.
	WordBase
	// WordMark is a nonspacing or spacing combining mark, other than a
	// variation selector, so a decomposed "é" or a Devanagari vowel sign
	// stays in its word. It only follows a letter, digit or mark.
	WordMark
	// WordJoiner is ZERO WIDTH NON-JOINER or ZERO WIDTH JOINER, which
	// Persian and Indic text writes inside words. It only follows a
	// letter, digit or mark.
	WordJoiner
)

// WordRuneKind classifies a non-ASCII rune for bare words. Enclosing
// marks, variation selectors, other numbers (such as ½ or ²), symbols,
// emoji, punctuation and spaces are WordNone, as is utf8.RuneError,
// which a byte that is not UTF-8 decodes to.
func WordRuneKind(r rune) WordRune {
	switch {
	case unicode.IsLetter(r) || unicode.Is(unicode.Nd, r):
		return WordBase
	case r == '‌' || r == '‍':
		return WordJoiner
	case (unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Mc, r)) && !unicode.Is(unicode.Variation_Selector, r):
		return WordMark
	}
	return WordNone
}

// bareQuerySegment reports whether key can be written bare in a query
// path: it is not empty and reads back as one bare search word holding
// no `.`, `*`, `?` or backslash.
func bareQuerySegment(key string) bool {
	if key == "" {
		return false
	}
	afterBase := false
	for i := 0; i < len(key); {
		c := key[i]
		if c < utf8.RuneSelf {
			if c == '.' || c == '*' || c == '?' || !IsWordByte(c) {
				return false
			}
			afterBase = IsASCIIAlnum(c)
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(key[i:])
		switch WordRuneKind(r) {
		case WordBase:
			afterBase = true
		case WordMark:
			if !afterBase {
				return false
			}
		case WordJoiner:
			if !afterBase {
				return false
			}
			afterBase = false
		default:
			return false
		}
		i += size
	}
	return true
}
