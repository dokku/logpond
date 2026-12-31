package ingest

import "unsafe"

// The canonical string encoding (#143, PRD §7.2). A schema version 2
// segment stores an event's line with its message value cut out, and
// the line is rebuilt by putting the message back in this encoding, so
// the encoding is fixed for good: every later reader must write the
// same bytes. It is Logpond's own code, not encoding/json, so that a Go
// release cannot change it.
//
// The value is wrapped in double quotes. `"` and `\` are escaped with a
// backslash; backspace, form feed, line feed, carriage return and tab
// take their short forms; every other byte below 0x20 is `\u00` and two
// lowercase hex digits; every other byte is copied as it is (0x7F, `/`,
// `<`, `>`, `&`, U+2028, U+2029 and all non-ASCII UTF-8 included).

const canonicalHex = "0123456789abcdef"

// AppendCanonicalString appends s to dst as a JSON string in the
// canonical encoding.
func AppendCanonicalString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	dst = appendCanonicalBody(dst, s)
	return append(dst, '"')
}

// appendCanonicalBody appends s's escaped bytes without the quotes.
func appendCanonicalBody(dst []byte, s string) []byte {
	start := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x20 && b != '"' && b != '\\' {
			continue
		}
		dst = append(dst, s[start:i]...)
		start = i + 1
		switch b {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', canonicalHex[b>>4], canonicalHex[b&0xf])
		}
	}
	return append(dst, s[start:]...)
}

// CanonicalStringLen is len(AppendCanonicalString(nil, s)) without the
// allocation.
func CanonicalStringLen(s string) int {
	n := len(s) + 2
	for i := 0; i < len(s); i++ {
		n += int(canonicalExtra[s[i]])
	}
	return n
}

// canonicalExtra is how many bytes the encoding of each byte adds to
// the byte itself: 1 for a short escape, 5 for a \u00xx one.
var canonicalExtra = func() (t [256]uint8) {
	for b := 0; b < 0x20; b++ {
		t[b] = 5
	}
	for _, b := range []byte{'"', '\\', '\b', '\f', '\n', '\r', '\t'} {
		t[b] = 1
	}
	return t
}()

// RebuildLine is the line of an event stored as its message and the
// rest of the line: rest with the message's canonical encoding put
// back at byte offset at. A negative at is a whole-line event, whose
// rest is the line. An offset past rest's end, which no stored row
// has, puts the message at the end.
func RebuildLine(message, rest string, at int) string {
	if at < 0 {
		return rest
	}
	if at > len(rest) {
		at = len(rest)
	}
	out := make([]byte, 0, len(rest)+CanonicalStringLen(message))
	out = append(out, rest[:at]...)
	out = AppendCanonicalString(out, message)
	out = append(out, rest[at:]...)
	return bytesString(out)
}

// bytesString is b as a string without a second copy. b must not be
// used again.
func bytesString(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

// RebuildLinePrefix is the start of RebuildLine's line from the start
// of its parts: message and rest are leading parts of the stored
// values, and messageWhole says message is all of it. The result is
// the whole line when both parts are whole, and otherwise at least as
// long as the shorter part given, so a caller that read the first n
// characters of each column has the line's first n bytes.
func RebuildLinePrefix(message string, messageWhole bool, rest string, at int) string {
	if at < 0 || at > len(rest) {
		// A whole-line event, or the message starts past what was read
		// of rest: the line starts with rest's bytes.
		return rest
	}
	out := make([]byte, 0, len(rest)+CanonicalStringLen(message))
	out = append(out, rest[:at]...)
	out = append(out, '"')
	out = appendCanonicalBody(out, message)
	if !messageWhole {
		return bytesString(out)
	}
	out = append(out, '"')
	out = append(out, rest[at:]...)
	return bytesString(out)
}
