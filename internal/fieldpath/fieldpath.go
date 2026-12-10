// Package fieldpath parses the dotted paths that address a value inside
// a JSON object, such as a source's extraction candidates.
//
// Segments are separated by dots. A segment that starts with a double
// quote is quoted: it runs to the closing quote and may hold dots, with
// \" and \\ as its only escapes (label."com.dokku.app-name"). Any other
// segment is bare and runs to the next dot, so a path without quoted
// segments means exactly what strings.Split(path, ".") gives.
package fieldpath

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Segment is one step of a Path. Quoted segments are always object
// keys; bare segments of digits also index into arrays.
type Segment struct {
	Key    string
	Quoted bool
}

// Path is a parsed field path.
type Path []Segment

// Error describes a malformed path. Positions are 1-based byte offsets
// into the path as written.
type Error struct {
	Path string
	Msg  string
}

func (e *Error) Error() string {
	if e.Path == "" {
		return e.Msg
	}
	return fmt.Sprintf("path %s: %s", displayPath(e.Path), e.Msg)
}

// displayPath shows a path in backticks, as written, so byte positions
// line up with it. A path holding a backtick, a control character or
// invalid UTF-8 would garble a one-line config error, so it is shown
// Go-quoted instead.
func displayPath(s string) string {
	if !utf8.ValidString(s) || strings.ContainsFunc(s, func(r rune) bool { return r == '`' || unicode.IsControl(r) }) {
		return strconv.Quote(s)
	}
	return "`" + s + "`"
}

const emptyKeyHint = `write an empty key as ""`

// Parse splits s into segments. It rejects the empty path, empty bare
// segments, unterminated quoted segments, escapes other than \" and \\,
// and anything but a dot or the end after a closing quote.
func Parse(s string) (Path, error) {
	if s == "" {
		return nil, &Error{Msg: "empty path"}
	}
	fail := func(format string, args ...any) (Path, error) {
		return nil, &Error{Path: s, Msg: fmt.Sprintf(format, args...)}
	}
	var p Path
	i := 0
	for {
		if i == len(s) {
			return fail("empty segment at the end; %s", emptyKeyHint)
		}
		if s[i] == '"' {
			start := i
			var b strings.Builder
			closed := false
			for i++; i < len(s); {
				c := s[i]
				if c == '"' {
					closed = true
					i++
					break
				}
				if c == '\\' {
					if i+1 == len(s) {
						break
					}
					next := s[i+1]
					if next != '"' && next != '\\' {
						r, size := utf8.DecodeRuneInString(s[i+1:])
						esc := `\` + string(r)
						if (r == utf8.RuneError && size <= 1) || !unicode.IsPrint(r) {
							esc = strconv.Quote(s[i : i+1+size])
						}
						return fail(`invalid escape %s at byte %d; only \" and \\ are allowed in a quoted segment`, esc, i+1)
					}
					b.WriteByte(next)
					i += 2
					continue
				}
				b.WriteByte(c)
				i++
			}
			if !closed {
				return fail("unterminated quoted segment starting at byte %d", start+1)
			}
			p = append(p, Segment{Key: b.String(), Quoted: true})
			if i == len(s) {
				return p, nil
			}
			if s[i] != '.' {
				r, _ := utf8.DecodeRuneInString(s[i:])
				return fail(`unexpected %q at byte %d after a quoted segment; expected "." or the end of the path`, string(r), i+1)
			}
			i++
			continue
		}
		end := strings.IndexByte(s[i:], '.')
		if end == 0 {
			return fail("empty segment at byte %d; %s", i+1, emptyKeyHint)
		}
		if end < 0 {
			return append(p, Segment{Key: s[i:]}), nil
		}
		p = append(p, Segment{Key: s[i : i+end]})
		i += end + 1
	}
}
