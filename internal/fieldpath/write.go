package fieldpath

import (
	"strconv"
	"strings"
)

// #159: comparing and writing extraction paths (the grammar Parse
// reads). The query grammar's writer is QueryString.

// indexLike reports whether a bare segment with this key can index into
// an array: the extractor's lookup reads it with strconv.Atoi, which
// also takes a sign.
func indexLike(key string) bool {
	_, err := strconv.Atoi(key)
	return err == nil
}

// Equal reports whether p and q address the same value: the same keys
// in the same order. Quoting only matters for a key that could index an
// array (a bare one does, a quoted one never does), so `a.b` equals
// `"a".b` while `items.0` and `items."0"` differ.
func (p Path) Equal(q Path) bool {
	if len(p) != len(q) {
		return false
	}
	for i := range p {
		if p[i].Key != q[i].Key {
			return false
		}
		if p[i].Quoted != q[i].Quoted && indexLike(p[i].Key) {
			return false
		}
	}
	return true
}

// Step is one step from a JSON value to a child: an object key, or an
// array index when IsIndex is set.
type Step struct {
	Key     string
	Index   int
	IsIndex bool
}

// Write returns the extraction path that Parse reads back as steps. An
// array index is written bare. A key is quoted when Parse would read it
// differently bare: when it is empty, holds a dot, starts with a double
// quote, or could index an array. Keys holding a double quote or a
// backslash are quoted too, which Parse doesn't need but keeps the
// result easy to read. It returns "" for no steps.
func Write(steps []Step) string {
	var b strings.Builder
	for i, s := range steps {
		if i > 0 {
			b.WriteByte('.')
		}
		switch {
		case s.IsIndex:
			b.WriteString(strconv.Itoa(s.Index))
		case s.Key == "" || strings.ContainsAny(s.Key, `."\`) || indexLike(s.Key):
			b.WriteByte('"')
			for j := 0; j < len(s.Key); j++ {
				if c := s.Key[j]; c == '"' || c == '\\' {
					b.WriteByte('\\')
				}
				b.WriteByte(s.Key[j])
			}
			b.WriteByte('"')
		default:
			b.WriteString(s.Key)
		}
	}
	return b.String()
}
