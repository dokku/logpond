package ingest

import (
	"strings"
	"unicode/utf8"
)

// validUTF8 returns b as a string that is valid UTF-8 (#323). DuckDB
// refuses invalid UTF-8 in a VARCHAR, and one such row fails its whole
// appender batch, so every string an event stores must be valid. Each
// byte that does not start a valid sequence becomes U+FFFD, as
// encoding/json does when it decodes a string, so a raw line and the
// message and attributes decoded from it hold the same replacement
// characters. Unlike strings.ToValidUTF8, which replaces a run of
// invalid bytes with one U+FFFD, every byte is replaced. Valid input,
// nearly every line, costs one utf8.Valid scan and the copy string(b)
// makes anyway.
func validUTF8(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	var sb strings.Builder
	// Each replaced byte grows by 2 (U+FFFD is 3 bytes); room for one in
	// eight covers a few bad bytes in a line, and the builder grows past
	// it for more.
	sb.Grow(len(b) + len(b)/8 + 2)
	start := 0
	for i := 0; i < len(b); {
		if b[i] < utf8.RuneSelf {
			i++
			continue
		}
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			sb.Write(b[start:i])
			sb.WriteString("�")
			i++
			start = i
			continue
		}
		i += size
	}
	sb.Write(b[start:])
	return sb.String()
}
