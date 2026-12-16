package query

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

// MinDisplayLimit is the smallest non-zero display limit: a smaller one
// can cut a 4-byte character to nothing, and is never useful (#142).
const MinDisplayLimit = 256

// CutText returns s cut to at most limit bytes. The cut backs off at
// most 3 bytes to the start of a UTF-8 character, so it never splits a
// valid one and a run of invalid bytes never makes it scan further. A
// grapheme cluster (an emoji with a modifier) may still be split.
func CutText(s string, limit int64) string {
	if limit <= 0 || int64(len(s)) <= limit {
		return s
	}
	i := int(limit)
	for back := 0; back < utf8.UTFMax-1 && i > 0 && !utf8.RuneStart(s[i]); back++ {
		i--
	}
	if !utf8.RuneStart(s[i]) {
		i = int(limit)
	}
	return s[:i]
}

// CutAttributes cuts, in place, every string value in attrs longer than
// limit bytes, in nested objects and arrays too, and returns each cut
// value's path and full byte length (nil when nothing was cut). Keys,
// numbers, bools and nulls are never cut. Paths are written as
// internal/fieldpath reads them: dot-separated, a key holding a dot or
// starting with a double quote quoted, an array element its index.
func CutAttributes(attrs map[string]any, limit int64) map[string]int64 {
	if limit <= 0 {
		return nil
	}
	var out map[string]int64
	var walk func(prefix string, v any) any
	walk = func(prefix string, v any) any {
		switch x := v.(type) {
		case string:
			if int64(len(x)) > limit {
				if out == nil {
					out = map[string]int64{}
				}
				out[prefix] = int64(len(x))
				return CutText(x, limit)
			}
		case map[string]any:
			for k, val := range x {
				x[k] = walk(joinPath(prefix, quoteSegment(k)), val)
			}
		case []any:
			for i, val := range x {
				x[i] = walk(joinPath(prefix, strconv.Itoa(i)), val)
			}
		}
		return v
	}
	for k, v := range attrs {
		attrs[k] = walk(quoteSegment(k), v)
	}
	return out
}

func joinPath(prefix, seg string) string {
	if prefix == "" {
		return seg
	}
	return prefix + "." + seg
}

// quoteSegment writes an object key as a path segment: bare unless it
// is empty, holds a dot, or starts with a double quote.
func quoteSegment(k string) string {
	if k != "" && !strings.Contains(k, ".") && !strings.HasPrefix(k, `"`) {
		return k
	}
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	return `"` + r.Replace(k) + `"`
}
