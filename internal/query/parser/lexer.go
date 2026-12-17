// Package parser implements Logpond's Datadog-style search bar parser
// (PRD §7.3.2 / §7.3.3). It converts a single line of query text into
// the canonical filter tree from §7.3.1 plus a free-text search string.
package parser

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

type tokenKind int

const (
	tkEOF tokenKind = iota
	tkIdent
	tkString
	tkColon
	tkAt
	tkLParen
	tkRParen
	tkLBracket
	tkRBracket
	tkLBrace
	tkRBrace
	tkComma
	tkGt
	tkGte
	tkLt
	tkLte
)

func (k tokenKind) String() string {
	switch k {
	case tkEOF:
		return "EOF"
	case tkIdent:
		return "ident"
	case tkString:
		return "string"
	case tkColon:
		return ":"
	case tkAt:
		return "@"
	case tkLParen:
		return "("
	case tkRParen:
		return ")"
	case tkLBracket:
		return "["
	case tkRBracket:
		return "]"
	case tkLBrace:
		return "{"
	case tkRBrace:
		return "}"
	case tkComma:
		return ","
	case tkGt:
		return ">"
	case tkGte:
		return ">="
	case tkLt:
		return "<"
	case tkLte:
		return "<="
	}
	return "unknown"
}

// token is one lexer output. For idents and strings, text holds the
// value (with quoted-string escapes already resolved). col is the
// 1-based column the token begins at.
type token struct {
	kind tokenKind
	text string
	col  int
}

// lexErr is returned when the lexer cannot consume the next character.
type lexErr struct {
	Col int
	Msg string
}

func (e lexErr) Error() string { return fmt.Sprintf("at col %d: %s", e.Col, e.Msg) }

// tokenize splits input into tokens. Whitespace is skipped between
// tokens. An identifier is a run of ASCII letters, digits and
// `_.-*?/+` (isIdentByte), the escapes `\*`, `\?` and `\\` (kept as
// written in the token), and non-ASCII word runes (wordRuneKind); any
// other character outside a quoted string is either punctuation or an
// error.
func tokenize(input string) ([]token, error) {
	var toks []token
	i := 0
	for i < len(input) {
		c := input[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
			continue
		}
		col := i + 1
		switch c {
		case ':':
			toks = append(toks, token{kind: tkColon, col: col})
			i++
			continue
		case '@':
			toks = append(toks, token{kind: tkAt, col: col})
			i++
			continue
		case '(':
			toks = append(toks, token{kind: tkLParen, col: col})
			i++
			continue
		case ')':
			toks = append(toks, token{kind: tkRParen, col: col})
			i++
			continue
		case '[':
			toks = append(toks, token{kind: tkLBracket, col: col})
			i++
			continue
		case ']':
			toks = append(toks, token{kind: tkRBracket, col: col})
			i++
			continue
		case '{':
			toks = append(toks, token{kind: tkLBrace, col: col})
			i++
			continue
		case '}':
			toks = append(toks, token{kind: tkRBrace, col: col})
			i++
			continue
		case ',':
			toks = append(toks, token{kind: tkComma, col: col})
			i++
			continue
		case '>':
			if i+1 < len(input) && input[i+1] == '=' {
				toks = append(toks, token{kind: tkGte, col: col})
				i += 2
			} else {
				toks = append(toks, token{kind: tkGt, col: col})
				i++
			}
			continue
		case '<':
			if i+1 < len(input) && input[i+1] == '=' {
				toks = append(toks, token{kind: tkLte, col: col})
				i += 2
			} else {
				toks = append(toks, token{kind: tkLt, col: col})
				i++
			}
			continue
		case '"':
			start := i
			i++
			var sb strings.Builder
			closed := false
			for i < len(input) {
				if input[i] == '\\' && i+1 < len(input) {
					next := input[i+1]
					switch next {
					case '"':
						sb.WriteByte('"')
					case '\\':
						sb.WriteByte('\\')
					default:
						sb.WriteByte('\\')
						sb.WriteByte(next)
					}
					i += 2
					continue
				}
				if input[i] == '"' {
					closed = true
					i++
					break
				}
				sb.WriteByte(input[i])
				i++
			}
			if !closed {
				return nil, lexErr{Col: start + 1, Msg: "unclosed quoted string"}
			}
			if !utf8.ValidString(input[start:i]) {
				return nil, lexErr{Col: start + 1, Msg: "invalid UTF-8"}
			}
			toks = append(toks, token{kind: tkString, text: sb.String(), col: start + 1})
			continue
		}

		// Bare identifier: greedily consume identifier characters.
		start := i
		// afterBase: the last rune was a letter, digit or mark, which a
		// mark or joiner may follow.
		afterBase := false
	word:
		for i < len(input) {
			if c := input[i]; c < utf8.RuneSelf {
				if c == '\\' {
					// `\*`, `\?` and `\\` are a literal `*`, `?` and `\`
					// (#321); the token keeps them as written, for the
					// parser to tell a wildcard from a literal.
					if i+1 < len(input) && (input[i+1] == '*' || input[i+1] == '?' || input[i+1] == '\\') {
						afterBase = false
						i += 2
						continue
					}
					return nil, lexErr{Col: i + 1, Msg: `a backslash outside quotes must be followed by *, ? or \`}
				}
				if !isIdentByte(c) {
					break
				}
				afterBase = isASCIIAlnum(c)
				i++
				continue
			}
			r, size := utf8.DecodeRuneInString(input[i:])
			switch wordRuneKind(r) {
			case wordBase:
				afterBase = true
			case wordMark:
				if !afterBase {
					break word
				}
			case wordJoiner:
				if !afterBase {
					break word
				}
				afterBase = false
			default:
				break word
			}
			i += size
		}
		if i == start {
			r, size := utf8.DecodeRuneInString(input[i:])
			if r == utf8.RuneError && size == 1 {
				return nil, lexErr{Col: col, Msg: "invalid UTF-8"}
			}
			return nil, lexErr{Col: col, Msg: fmt.Sprintf("unexpected character %q", r)}
		}
		toks = append(toks, token{kind: tkIdent, text: input[start:i], col: col})
	}
	toks = append(toks, token{kind: tkEOF, col: len(input) + 1})
	return toks, nil
}

type wordRune int

const (
	wordNone wordRune = iota
	// wordBase starts or continues a word: a letter, or a decimal digit
	// in any script.
	wordBase
	// wordMark is a nonspacing or spacing combining mark, other than a
	// variation selector, so a decomposed "é" or a Devanagari vowel sign
	// stays in its word. It only follows a letter, digit or mark.
	wordMark
	// wordJoiner is ZERO WIDTH NON-JOINER or ZERO WIDTH JOINER, which
	// Persian and Indic text writes inside words. It only follows a
	// letter, digit or mark.
	wordJoiner
)

// wordRuneKind classifies a non-ASCII rune for bare words (#317).
// Enclosing marks, variation selectors, other numbers (such as ½ or ²),
// symbols, emoji, punctuation and spaces are wordNone, as is
// utf8.RuneError, which a byte that is not UTF-8 decodes to.
func wordRuneKind(r rune) wordRune {
	switch {
	case unicode.IsLetter(r) || unicode.Is(unicode.Nd, r):
		return wordBase
	case r == '\u200c' || r == '\u200d':
		return wordJoiner
	case (unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Mc, r)) && !unicode.Is(unicode.Variation_Selector, r):
		return wordMark
	}
	return wordNone
}

// IsNonASCIIWordRune reports whether r, a rune outside ASCII, may be
// part of a bare word: a letter, a decimal digit, a combining mark or a
// zero-width joiner. It does not check that a mark or joiner follows a
// letter or digit.
func IsNonASCIIWordRune(r rune) bool { return wordRuneKind(r) != wordNone }

// SuggestTokenStart returns where the token that ends at end begins in
// s, for autocomplete: the run of ASCII letters, digits, `_`, `.` and
// `-` and of non-ASCII word runes before end, so the token under the
// cursor of `café` is `café`. The UI's and the API's suggesters share it.
func SuggestTokenStart(s string, end int) int {
	for end > 0 {
		r, size := utf8.DecodeLastRuneInString(s[:end])
		if r < utf8.RuneSelf {
			if !isASCIIAlnum(byte(r)) && r != '_' && r != '.' && r != '-' {
				break
			}
		} else if !IsNonASCIIWordRune(r) {
			break
		}
		end -= size
	}
	return end
}

func isASCIIAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

func isIdentByte(c byte) bool {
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
