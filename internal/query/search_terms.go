package query

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// A free-text search (the top-level `search` of a request, a `search`
// leaf's value, and what the search bar's parser puts there) is a list
// of terms (#321), every one of which must match the event's message or
// its raw line, ignoring case.
//
// Whitespace (ASCII space, tab, CR and LF) separates terms. A run in
// double quotes is a phrase, matched exactly as written, spaces
// included, in which `\"` is a quote and `\\` a backslash; a quote left
// open runs to the end. Anything else is a word, which ends at
// whitespace or at a `"` (which starts a phrase). In a word, `\*`, `\?`
// and `\\` are a literal `*`, `?` and `\`, and any other backslash is
// itself. A word holding an unescaped `*` or `?` is a wildcard term
// (wildcard.go): `?` is one character that is not whitespace, `*` any
// run of such characters, and `**` any run of characters at all. A word
// with neither is a plain term, as a phrase is.
//
// A phrase that is empty or only whitespace (Unicode's, as
// strings.TrimSpace reads it), a word of such whitespace, and a word of
// only stars are no term, so a search of nothing else matches every
// event.

// A term runs in SQL as an RE2 regexp (searchTermSQL) only while the
// regexp stays small: past about 10KB of pattern, or about 3,000
// positions, DuckDB's RE2 runs out of DFA memory on text that keeps
// many positions live and falls back to an engine that is hundreds of
// times slower (#321's measurements). Both limits sit at least 1.7
// times below the smallest cliff measured.
const (
	// MaxSearchPositions caps a term's positions: a plain term's
	// characters, and a wildcard word's characters, `?` and runs of
	// stars, after dropping stars at either end. It also bounds the
	// live tail's automaton for a wildcard word.
	MaxSearchPositions = 1024
	// MaxSearchPattern caps the bytes of a term's RE2 pattern, which
	// grows with each `?` and `*` and each character with more than one
	// case form.
	MaxSearchPattern = 6 << 10
)

// CheckWildcard reports a wildcard word too large to run: more than
// MaxSearchPositions positions or a pattern of more than
// MaxSearchPattern bytes. ValidateSearch and the search bar's parser
// refuse such a word; quoting it searches for it literally.
func CheckWildcard(word string) error {
	elems := parseWildcard(word)
	if len(elems) > MaxSearchPositions {
		return fmt.Errorf("wildcard word %q has %d characters, more than %d; quote it to search for it literally", shorten(word), len(elems), MaxSearchPositions)
	}
	if n := len(wildPattern(elems)); n > MaxSearchPattern {
		return fmt.Errorf("wildcard word %q has too many ? and * for its length (a %d-byte pattern, more than %d); quote it to search for it literally", shorten(word), n, MaxSearchPattern)
	}
	return nil
}

// SearchTerm is one term of a search.
type SearchTerm struct {
	// Text is a plain term's text, escapes resolved, or a wildcard
	// term's word as written, escapes kept.
	Text string
	// Wildcard is set for a word holding an unescaped `*` or `?`.
	Wildcard bool
}

// SearchTerms returns the terms of search in the order they first
// appear, once each: a term repeated with any case is dropped, since it
// cannot change the answer.
func SearchTerms(search string) []SearchTerm {
	var out []SearchTerm
	var seen map[string]bool
	for i := 0; ; {
		t, next, ok := nextSearchTerm(search, i)
		if !ok {
			return out
		}
		i = next
		key := "p" + strings.ToLower(t.Text)
		if t.Wildcard {
			key = "w" + strings.ToLower(t.Text)
		}
		if seen == nil {
			seen = map[string]bool{}
		}
		if !seen[key] {
			seen[key] = true
			out = append(out, t)
		}
	}
}

// AllSearchTerms is SearchTerms without dropping repeats.
func AllSearchTerms(search string) []SearchTerm {
	var out []SearchTerm
	for i := 0; ; {
		t, next, ok := nextSearchTerm(search, i)
		if !ok {
			return out
		}
		i = next
		out = append(out, t)
	}
}

// FormatSearchTerm writes t in the search syntax: a wildcard term as
// its word; a plain term as it is when it reads back as one plain word
// (no whitespace, `"`, `*`, `?` or `\`), else as a phrase
// (QuoteSearchTerm). A word and a phrase of the same text match alike.
func FormatSearchTerm(t SearchTerm) string {
	if t.Wildcard {
		return t.Text
	}
	for i := 0; i < len(t.Text); i++ {
		switch c := t.Text[i]; {
		case isSearchSpace(c), c == '"', c == '*', c == '?', c == '\\':
			return QuoteSearchTerm(t.Text)
		}
	}
	return t.Text
}

// QuoteSearchTerm writes text as a phrase of the search syntax: in
// double quotes, with `\` and `"` escaped.
func QuoteSearchTerm(text string) string {
	var sb strings.Builder
	sb.Grow(len(text) + 2)
	sb.WriteByte('"')
	for i := 0; i < len(text); i++ {
		if c := text[i]; c == '"' || c == '\\' {
			sb.WriteByte('\\')
		}
		sb.WriteByte(text[i])
	}
	sb.WriteByte('"')
	return sb.String()
}

// JoinSearch joins two searches into one whose terms are both's (#321):
// each side's terms are written again (FormatSearchTerm), so an open
// quote or a trailing backslash on one side can't take in the other.
func JoinSearch(a, b string) string {
	var parts []string
	for _, s := range []string{a, b} {
		for _, t := range AllSearchTerms(s) {
			parts = append(parts, FormatSearchTerm(t))
		}
	}
	return strings.Join(parts, " ")
}

// ErrInvalidSearch is wrapped by ValidateSearch's errors.
var ErrInvalidSearch = errors.New("invalid search")

// ValidSearchText reports a search that can't be bound at all: one that
// isn't valid UTF-8. The executor checks only this, so a stored search
// with an over-limit wildcard word still runs, matching the word as its
// literal text; requests that bring a new search check ValidateSearches.
func ValidSearchText(search string) error {
	if !utf8.ValidString(search) {
		return fmt.Errorf("%w: search is not valid UTF-8", ErrInvalidSearch)
	}
	return nil
}

// ValidateSearches runs ValidateSearch on a request's search and on
// every search leaf of its filter. API request bodies, live tail
// subscriptions and new saved queries check it, so a wildcard word
// over the limits is refused where it comes in (#321).
func ValidateSearches(search string, filter Node) error {
	if err := ValidateSearch(search); err != nil {
		return err
	}
	return walkSearchValues(filter, ValidateSearch)
}

func walkSearchValues(n Node, fn func(string) error) error {
	switch x := n.(type) {
	case Group:
		for _, c := range x.Children {
			if err := walkSearchValues(c, fn); err != nil {
				return err
			}
		}
	case Leaf:
		if x.Op == OpSearch {
			if s, ok := x.Value.(string); ok {
				return fn(s)
			}
		}
	}
	return nil
}

// ValidateSearch reports a search that can't be run when it comes in:
// one that isn't valid UTF-8 (DuckDB can't bind it), or one with a
// wildcard word that CheckWildcard refuses.
func ValidateSearch(search string) error {
	if !utf8.ValidString(search) {
		return fmt.Errorf("%w: search is not valid UTF-8", ErrInvalidSearch)
	}
	for i := 0; ; {
		t, next, ok := nextSearchTerm(search, i)
		if !ok {
			return nil
		}
		i = next
		if t.Wildcard {
			if err := CheckWildcard(t.Text); err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidSearch, err)
			}
		}
	}
}

func shorten(s string) string {
	if len(s) <= 40 {
		return s
	}
	cut := 40
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

func isSearchSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

// isWordEscape reports whether c may follow a backslash in a word.
func isWordEscape(c byte) bool { return c == '*' || c == '?' || c == '\\' }

// nextSearchTerm returns the first term of search at or after byte i,
// and the byte after it. A word without escapes, a wildcard word and a
// phrase without escapes are substrings of search, so reading them
// allocates nothing; a plain word or phrase with an escape is copied,
// unescaped. ok is false when no term is left.
// HasStarWord reports whether search holds a word of only stars outside
// quotes, which SearchTerms drops as matching everything. The startup
// warning reads it: before #321 such a word was the literal `*`.
func HasStarWord(search string) bool {
	for i := 0; i < len(search); {
		switch {
		case isSearchSpace(search[i]):
			i++
		case search[i] == '"':
			for i++; i < len(search) && search[i] != '"'; i++ {
				if search[i] == '\\' {
					i++
				}
			}
			i++
		default:
			start := i
			for i < len(search) && !isSearchSpace(search[i]) && search[i] != '"' {
				i++
			}
			if strings.Trim(search[start:i], "*") == "" {
				return true
			}
		}
	}
	return false
}

func nextSearchTerm(search string, i int) (term SearchTerm, next int, ok bool) {
	for i < len(search) {
		for i < len(search) && isSearchSpace(search[i]) {
			i++
		}
		if i == len(search) {
			break
		}
		if search[i] != '"' {
			start := i
			escaped, wild, stars := false, false, true
			for i < len(search) && !isSearchSpace(search[i]) && search[i] != '"' {
				c := search[i]
				if c == '\\' && i+1 < len(search) && isWordEscape(search[i+1]) {
					escaped = true
					stars = false
					i += 2
					continue
				}
				if c == '*' || c == '?' {
					wild = true
				}
				if c != '*' {
					stars = false
				}
				i++
			}
			word := search[start:i]
			switch {
			case stars, strings.TrimSpace(word) == "":
				continue
			case wild:
				return SearchTerm{Text: word, Wildcard: true}, i, true
			case escaped:
				return SearchTerm{Text: unescapeWord(word)}, i, true
			}
			return SearchTerm{Text: word}, i, true
		}
		i++
		start := i
		escaped := false
		for i < len(search) && search[i] != '"' {
			if search[i] == '\\' && i+1 < len(search) {
				escaped = true
				i++
			}
			i++
		}
		end := i
		if end > len(search) {
			end = len(search)
		}
		if i < len(search) {
			i++ // the closing quote
		}
		phrase := search[start:end]
		if strings.TrimSpace(phrase) == "" {
			continue
		}
		if escaped {
			phrase = unescapePhrase(phrase)
		}
		return SearchTerm{Text: phrase}, i, true
	}
	return SearchTerm{}, len(search), false
}

// unescapePhrase resolves `\"` and `\\`; any other backslash stays, as
// the search bar's lexer keeps it.
func unescapePhrase(s string) string {
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) && (s[i+1] == '"' || s[i+1] == '\\') {
			i++
		}
		sb.WriteByte(s[i])
	}
	return sb.String()
}

// WordTerm returns the term a word of the search syntax (no whitespace
// or `"`) is, as nextSearchTerm reads it: a wildcard term when it holds
// an unescaped `*` or `?`, else a plain term with its escapes resolved.
// ok is false for a word of only stars, which is no term.
func WordTerm(word string) (SearchTerm, bool) {
	t, _, ok := nextSearchTerm(word, 0)
	return t, ok
}

// HasWildcard reports whether word holds an unescaped `*` or `?`.
func HasWildcard(word string) bool {
	for i := 0; i < len(word); i++ {
		switch c := word[i]; {
		case c == '\\' && i+1 < len(word) && isWordEscape(word[i+1]):
			i++
		case c == '*' || c == '?':
			return true
		}
	}
	return false
}

// UnescapeWord resolves a word's `\*`, `\?` and `\\` escapes.
func UnescapeWord(s string) string { return unescapeWord(s) }

// unescapeWord resolves `\*`, `\?` and `\\`; any other backslash stays.
func unescapeWord(s string) string {
	if strings.IndexByte(s, '\\') < 0 {
		return s
	}
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) && isWordEscape(s[i+1]) {
			i++
		}
		sb.WriteByte(s[i])
	}
	return sb.String()
}
