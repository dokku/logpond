package query

import (
	"encoding/hex"
	"slices"
	"strings"
)

// The DuckDB driver binds a Go string as a C string, which ends at its
// first NUL byte, so a value holding one would be compared cut (#406).
// Such a value is bound as hex and decoded in the statement. Every other
// value keeps the plain "?".

const nulParam = "decode(unhex(?))"

func hasNUL(s string) bool { return strings.IndexByte(s, 0) >= 0 }

// textArg is the SQL for bound text s and the argument it takes.
func textArg(s string) (string, string) {
	if hasNUL(s) {
		return nulParam, hex.EncodeToString([]byte(s))
	}
	return "?", s
}

// textParam is textArg for a value of any bound type.
func textParam(v any) (string, any) {
	if s, ok := v.(string); ok {
		return textArg(s)
	}
	return "?", v
}

// textList is the SQL that unnests a bound list of texts, one a row, and
// the argument it takes.
func textList(vals []string) (string, []string) {
	if !slices.ContainsFunc(vals, hasNUL) {
		return "unnest(?::VARCHAR[])", vals
	}
	enc := make([]string, len(vals))
	for i, v := range vals {
		enc[i] = hex.EncodeToString([]byte(v))
	}
	return "decode(unhex(unnest(?::VARCHAR[])))", enc
}
