// Package fieldpath parses the dotted paths that address a value inside
// a JSON object, such as a source's extraction candidates.
//
// Segments are separated by dots. A segment that starts with a double
// quote is quoted: it runs to the closing quote and may hold dots, with
// \" and \\ as its only escapes (label."com.dokku.app-name"). Any other
// segment is bare and runs to the next dot, so a path without quoted
// segments means exactly what strings.Split(path, ".") gives.
//
// The query engine reads attribute paths in the same syntax (#224):
// ParseQuery accepts the subset DuckDB's JSON paths can address,
// QueryString writes the canonical form fields are stored in, and
// JSONPath writes the DuckDB path.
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
func Parse(s string) (Path, error) { return parse(s, false) }

// ParseQuery parses an attribute path the query engine reads (the part
// of a search field after `attributes.`). On top of Parse it refuses
// what DuckDB's JSON paths can't address or would read as path syntax:
// a key named `*` (a wildcard even when quoted), an empty key, a `"`,
// `[` or `]` inside a bare segment, a NUL byte and invalid UTF-8.
// Query paths are a subset of extraction paths.
func ParseQuery(s string) (Path, error) {
	if !utf8.ValidString(s) {
		return nil, &Error{Path: s, Msg: "not valid UTF-8"}
	}
	return parse(s, true)
}

// Canonical parses s with ParseQuery and returns its QueryString.
func Canonical(s string) (string, error) {
	p, err := ParseQuery(s)
	if err != nil {
		return "", err
	}
	return p.QueryString(), nil
}

const noEmptyKey = "an empty key can't be searched"

func parse(s string, query bool) (Path, error) {
	if s == "" {
		return nil, &Error{Msg: "empty path"}
	}
	fail := func(format string, args ...any) (Path, error) {
		return nil, &Error{Path: s, Msg: fmt.Sprintf(format, args...)}
	}
	emptyHint := emptyKeyHint
	if query {
		emptyHint = noEmptyKey
	}
	var p Path
	i := 0
	for {
		if i == len(s) {
			return fail("empty segment at the end; %s", emptyHint)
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
			if query {
				if msg := queryKeyError(b.String(), start); msg != "" {
					return fail("%s", msg)
				}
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
			return fail("empty segment at byte %d; %s", i+1, emptyHint)
		}
		key := s[i:]
		if end >= 0 {
			key = s[i : i+end]
		}
		if query {
			if msg := queryBareError(key, i); msg != "" {
				return fail("%s", msg)
			}
		}
		if end < 0 {
			return append(p, Segment{Key: key}), nil
		}
		p = append(p, Segment{Key: key})
		i += end + 1
	}
}

// queryKeyError is why a query path can't hold key, a segment starting
// at byte offset at, or "".
func queryKeyError(key string, at int) string {
	switch {
	case key == "":
		return fmt.Sprintf("empty key at byte %d; %s", at+1, noEmptyKey)
	case key == "*":
		return fmt.Sprintf("key * at byte %d can't be searched: it reads as a wildcard", at+1)
	case strings.IndexByte(key, 0) >= 0:
		return fmt.Sprintf("NUL byte in the segment at byte %d", at+1)
	}
	return ""
}

// queryBareError is queryKeyError for a bare segment, which also can't
// hold a quote or brackets: DuckDB would read `a[0]` as an array index.
func queryBareError(key string, at int) string {
	if msg := queryKeyError(key, at); msg != "" {
		return msg
	}
	if j := strings.IndexByte(key, '"'); j >= 0 {
		return fmt.Sprintf("unexpected \" at byte %d inside a segment; quote the whole segment", at+j+1)
	}
	if j := strings.IndexAny(key, "[]"); j >= 0 {
		return fmt.Sprintf("unexpected %q at byte %d; array elements can't be searched, so quote the key if it holds brackets: %s", key[j:j+1], at+j+1, quoteKey(key))
	}
	return ""
}
