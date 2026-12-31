package query

import "strings"

// SplitChange says why free-text term t may match differently on an
// event whose message is stored apart from the rest of its line (#143),
// or "" when it matches as before. Free text reads such an event's
// message and the rest of its line, not the line with the message
// inside it, so a term changes when it could match across the edge of
// the message or only the message's escaped spelling in the line:
//
//   - "quote or backslash": the term's text, wildcard escapes resolved,
//     holds a `"` or a `\`. A `"` bounds the message in the line
//     (`message":"Conn`), and a `\` only spells an escape there (`\n`).
//   - "wildcard": a wildcard word with a `?`, or with a `*` between
//     other characters. Either can stand for the `"` at the message's
//     edge, so `message*refused` could reach from the key into the
//     message. Stars at the ends of a word add nothing and do not count.
//   - "escaped character": the term holds `u00` and two hex digits, the
//     line's spelling of a control character (`\u001b`) without its
//     backslash.
func SplitChange(t SearchTerm) string {
	text := t.Text
	wild := false
	if t.Wildcard {
		var b strings.Builder
		for _, e := range parseWildcard(t.Text) {
			if e.kind == wLit {
				b.WriteRune(e.r)
			} else {
				wild = true
			}
		}
		text = b.String()
	}
	switch {
	case strings.ContainsAny(text, `"\`):
		return "quote or backslash"
	case wild:
		return "wildcard"
	case hasEscapedSpelling(text):
		return "escaped character"
	}
	return ""
}

// hasEscapedSpelling reports whether s holds `u00` and two hex digits,
// in any case.
func hasEscapedSpelling(s string) bool {
	for i := 0; i+5 <= len(s); i++ {
		if (s[i] == 'u' || s[i] == 'U') && s[i+1] == '0' && s[i+2] == '0' && isHex(s[i+3]) && isHex(s[i+4]) {
			return true
		}
	}
	return false
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}
