package fieldpath

import (
	"strings"
)

// QueryString writes p in the canonical form query paths are stored
// and shown in (#224): a segment is bare when it reads back as one bare
// search word without `.`, `*`, `?` or a backslash, and quoted
// otherwise, so `a."b"` and `"a".b` both give `a.b`, and a key holding
// dots gives `label."com.dokku.process-type"`.
//
// It is for query paths only. In an extraction path a bare segment of
// digits also indexes arrays, so writing the key `"0"` bare as `0`
// would change an extraction path's meaning.
func (p Path) QueryString() string {
	var b strings.Builder
	for i, s := range p {
		if i > 0 {
			b.WriteByte('.')
		}
		if bareQuerySegment(s.Key) {
			b.WriteString(s.Key)
		} else {
			writeQuoted(&b, s.Key)
		}
	}
	return b.String()
}

// Keys returns the path's keys.
func (p Path) Keys() []string {
	out := make([]string, len(p))
	for i, s := range p {
		out[i] = s.Key
	}
	return out
}

// QueryPathOf is the canonical query path of keys, as QueryString writes it.
func QueryPathOf(keys []string) string {
	p := make(Path, len(keys))
	for i, k := range keys {
		p[i] = Segment{Key: k}
	}
	return p.QueryString()
}

func quoteKey(key string) string {
	var b strings.Builder
	writeQuoted(&b, key)
	return b.String()
}

func writeQuoted(b *strings.Builder, key string) {
	b.WriteByte('"')
	for i := 0; i < len(key); i++ {
		if c := key[i]; c == '"' || c == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(key[i])
	}
	b.WriteByte('"')
}

// jsonBare reports whether DuckDB's JSON path reads key written bare as
// that key. Only plain names are written bare, which keeps the SQL of
// every path that worked before #224 the same.
func jsonBare(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if !IsASCIIAlnum(c) && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// JSONPath writes p as a DuckDB JSON path, `$.a."b.c"`. Inside quotes
// DuckDB takes `\"` and `\\` as its only escapes. A key named `*` (a
// wildcard even when quoted) and an empty key can't be written, and are
// an error. The result goes into SQL as a string literal with `'`
// doubled.
func (p Path) JSONPath() (string, error) {
	var b strings.Builder
	b.WriteString("$")
	for _, s := range p {
		switch s.Key {
		case "":
			return "", &Error{Path: p.QueryString(), Msg: noEmptyKey}
		case "*":
			return "", &Error{Path: p.QueryString(), Msg: "key * can't be searched: it reads as a wildcard"}
		}
		b.WriteByte('.')
		if jsonBare(s.Key) {
			b.WriteString(s.Key)
		} else {
			writeQuoted(&b, s.Key)
		}
	}
	return b.String(), nil
}

// Next splits the first segment off s, a path ParseQuery accepts, for a
// walk that must not allocate (the live-tail matcher, #142). A bare
// segment, or a quoted one without escapes, comes back as key, a
// substring of s. A quoted segment with escapes is unescaped into buf:
// escaped is true and the key is buf[:n], which the caller reads with
// m[string(buf[:n])] inside the index expression, where Go does not
// allocate. A key with escapes longer than buf comes back as key,
// allocated. more is false when the segment was the last; otherwise
// rest is what follows its dot.
func Next(s string, buf *[64]byte) (key string, n int, escaped bool, rest string, more bool) {
	if s == "" || s[0] != '"' {
		if j := strings.IndexByte(s, '.'); j >= 0 {
			return s[:j], 0, false, s[j+1:], true
		}
		return s, 0, false, "", false
	}
	end := -1
	hasEsc := false
	for i := 1; i < len(s); i++ {
		if s[i] == '\\' {
			hasEsc = true
			i++
			continue
		}
		if s[i] == '"' {
			end = i
			break
		}
	}
	if end < 0 {
		// Not a valid path; read the rest as one key.
		return s[1:], 0, false, "", false
	}
	if end+1 < len(s) && s[end+1] == '.' {
		rest, more = s[end+2:], true
	}
	body := s[1:end]
	if !hasEsc {
		return body, 0, false, rest, more
	}
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c == '\\' && i+1 < len(body) {
			i++
			c = body[i]
		}
		if n == len(buf) {
			return unescape(body), 0, false, rest, more
		}
		buf[n] = c
		n++
	}
	return "", n, true, rest, more
}

func unescape(body string) string {
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c == '\\' && i+1 < len(body) {
			i++
			c = body[i]
		}
		b.WriteByte(c)
	}
	return b.String()
}
