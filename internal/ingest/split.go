package ingest

import (
	"encoding/json"
	"strconv"
	"strings"

	"github.com/dokku/logpond/internal/fieldpath"
)

// The split at ingest (#143, PRD §7.2). An event's message is stored
// once: when the line holds the message as a JSON string in the
// canonical encoding, the event keeps the rest of the line and the byte
// offset the message goes back at, and the line is rebuilt on read.
// Any other event keeps its whole line.
//
// Byte exactness does not rest on the span finder below being right.
// The line is rebuilt as Rest[:at] + encode(Message) + Rest[at:], and
// an event splits only when the bytes cut out equal encode(Message),
// so the rebuilt line is the line received by construction. A span
// finder that is wrong can only turn a split event into a whole-line
// one.

// splitLine cuts message's value out of line when the value at path is
// exactly message's canonical encoding. It returns the rest of the
// line and the offset the encoding goes back at, or ok false for an
// event that keeps its whole line: an empty message, a value written
// with other escapes, or a path the finder does not resolve. An offset
// of 0 never splits (no JSON object starts with its message), so the
// zero Event is a whole-line event.
func splitLine(line, message string, path fieldpath.Path) (rest string, at int, ok bool) {
	if message == "" || len(path) == 0 {
		return "", 0, false
	}
	start, end, found := valueSpan(line, path)
	if !found || start <= 0 || start > maxSplitOffset || !isCanonical(line[start:end], message) {
		return "", 0, false
	}
	return line[:start] + line[end:], start, true
}

// maxSplitOffset is the largest offset message_at, an INTEGER column,
// holds.
const maxSplitOffset = 1<<31 - 1

// isCanonical reports whether enc is AppendCanonicalString(nil, s),
// without building it.
func isCanonical(enc, s string) bool {
	if len(enc) < len(s)+2 || enc[0] != '"' || enc[len(enc)-1] != '"' {
		return false
	}
	// The common case, a message with nothing to escape: its encoding
	// is its own bytes between the quotes.
	if len(enc) == len(s)+2 {
		return enc[1:len(enc)-1] == s && CanonicalStringLen(s) == len(enc)
	}
	if len(enc) != CanonicalStringLen(s) {
		return false
	}
	j := 1
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x20 && b != '"' && b != '\\' {
			if enc[j] != b {
				return false
			}
			j++
			continue
		}
		var esc [6]byte
		n := 2
		esc[0] = '\\'
		switch b {
		case '"', '\\':
			esc[1] = b
		case '\b':
			esc[1] = 'b'
		case '\f':
			esc[1] = 'f'
		case '\n':
			esc[1] = 'n'
		case '\r':
			esc[1] = 'r'
		case '\t':
			esc[1] = 't'
		default:
			esc[1], esc[2], esc[3], esc[4], esc[5] = 'u', '0', '0', canonicalHex[b>>4], canonicalHex[b&0xf]
			n = 6
		}
		if enc[j:j+n] != string(esc[:n]) {
			return false
		}
		j += n
	}
	return true
}

// spanDepth bounds how deep valueSpan follows nested values it passes
// over. The decoder has already accepted the line, so a deeper one is
// only not split.
const spanDepth = 10000

// valueSpan finds the bytes [start, end) of the value at path in the
// JSON object that line starts with. It follows lookup's rules (a
// quoted segment is an object key, a bare segment of digits indexes an
// array) and the decoder's rule for a key written twice (the last one
// wins). ok is false when the path leads nowhere or the text is not
// what the finder expects.
func valueSpan(line string, path fieldpath.Path) (start, end int, ok bool) {
	s := spanScanner{s: line}
	start = s.ws(0)
	for _, seg := range path {
		if start >= len(line) {
			return 0, 0, false
		}
		switch line[start] {
		case '{':
			start, ok = s.member(start, seg.Key)
		case '[':
			if seg.Quoted {
				return 0, 0, false
			}
			n, err := strconv.Atoi(seg.Key)
			if err != nil || n < 0 {
				return 0, 0, false
			}
			start, ok = s.element(start, n)
		default:
			return 0, 0, false
		}
		if !ok {
			return 0, 0, false
		}
	}
	end, ok = s.value(start)
	return start, end, ok
}

// spanScanner walks JSON text by byte offset. Each method takes the
// offset it starts at and reports false for text it does not expect.
type spanScanner struct{ s string }

// ws is the offset of the first byte at or after i that is not JSON
// white space.
func (p spanScanner) ws(i int) int {
	for i < len(p.s) {
		switch p.s[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// str is the offset after the string that starts at i, and whether it
// holds a backslash.
func (p spanScanner) str(i int) (end int, escaped, ok bool) {
	if i >= len(p.s) || p.s[i] != '"' {
		return 0, false, false
	}
	// A string with no backslash ends at the next quote.
	q := strings.IndexByte(p.s[i+1:], '"')
	if q < 0 {
		return 0, false, false
	}
	if strings.IndexByte(p.s[i+1:i+1+q], '\\') < 0 {
		return i + q + 2, false, true
	}
	for i++; i < len(p.s); i++ {
		switch p.s[i] {
		case '"':
			return i + 1, escaped, true
		case '\\':
			escaped = true
			i++
		}
	}
	return 0, false, false
}

// value is the offset after the value that starts at i.
func (p spanScanner) value(i int) (int, bool) {
	if i >= len(p.s) {
		return 0, false
	}
	switch p.s[i] {
	case '"':
		end, _, ok := p.str(i)
		return end, ok
	case '{', '[':
		depth := 0
		for i < len(p.s) {
			switch p.s[i] {
			case '"':
				end, _, ok := p.str(i)
				if !ok {
					return 0, false
				}
				i = end
				continue
			case '{', '[':
				if depth++; depth > spanDepth {
					return 0, false
				}
			case '}', ']':
				if depth--; depth == 0 {
					return i + 1, true
				}
			}
			i++
		}
		return 0, false
	}
	// A number or a literal ends at white space or punctuation.
	start := i
	for i < len(p.s) {
		switch p.s[i] {
		case ',', '}', ']', ' ', '\t', '\n', '\r':
			return i, i > start
		}
		i++
	}
	return i, i > start
}

// member is the offset of the value of key in the object that starts
// at i: the last one, when the key is written more than once.
func (p spanScanner) member(i int, key string) (at int, found bool) {
	i = p.ws(i + 1)
	if i < len(p.s) && p.s[i] == '}' {
		return 0, false
	}
	for {
		kend, escaped, ok := p.str(i)
		if !ok {
			return 0, false
		}
		v := p.ws(kend)
		if v >= len(p.s) || p.s[v] != ':' {
			return 0, false
		}
		v = p.ws(v + 1)
		if p.keyIs(i, kend, escaped, key) {
			at, found = v, true
		}
		end, ok := p.value(v)
		if !ok {
			return 0, false
		}
		i = p.ws(end)
		if i >= len(p.s) {
			return 0, false
		}
		switch p.s[i] {
		case ',':
			i = p.ws(i + 1)
		case '}':
			return at, found
		default:
			return 0, false
		}
	}
}

// keyIs reports whether the string at [i, end) is key. A key written
// with an escape is decoded as the decoder decodes it.
func (p spanScanner) keyIs(i, end int, escaped bool, key string) bool {
	if !escaped {
		return p.s[i+1:end-1] == key
	}
	var got string
	return json.Unmarshal([]byte(p.s[i:end]), &got) == nil && got == key
}

// element is the offset of element n of the array that starts at i.
func (p spanScanner) element(i, n int) (int, bool) {
	i = p.ws(i + 1)
	if i < len(p.s) && p.s[i] == ']' {
		return 0, false
	}
	for k := 0; ; k++ {
		if k == n {
			return i, i < len(p.s)
		}
		end, ok := p.value(i)
		if !ok {
			return 0, false
		}
		i = p.ws(end)
		if i >= len(p.s) || p.s[i] != ',' {
			return 0, false
		}
		i = p.ws(i + 1)
	}
}
