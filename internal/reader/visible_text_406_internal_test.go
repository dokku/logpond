package reader

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query"
)

func TestVisibleText(t *testing.T) {
	for in, want := range map[string]string{
		"plain": "plain", "": "",
		"tab\tkept":          "tab\tkept",
		"a\nb\r\nc":          `a\nb\r\nc`,
		"\x1b[31mred\x1b[0m": `\x1b[31mred\x1b[0m`,
		"\x00a\x07\x7f":      `\x00a\x07\x7f`,
		"\u009b31m \u0085":   `\u009b31m \u0085`,
		// Ordinary UTF-8 and a literal backslash stay as they are, also
		// next to an escape.
		"café 日本 \U0001f600 \u00a0 a\\nb": "café 日本 \U0001f600 \u00a0 a\\nb",
		// Bytes that are not UTF-8, as in a file name (#414); U+FFFD is text.
		"a\x9b31m\xff \ufffd": `a\x9b31m\xff` + " \ufffd",
		"é日\U0001f600\\x\x01": "é日\U0001f600\\x\\x01",
	} {
		if got := VisibleText(in); got != want {
			t.Errorf("VisibleText(%q) = %q, want %q", in, got, want)
		}
	}
}

// Every field of a text line is written visibly, the raw line shown in
// place of a message too; the level's own colour codes stay.
func TestTextLine_Control(t *testing.T) {
	s := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
	line := textLine(query.ResultEvent{Level: s("e\x1b"), Service: s("s\x1b"), Host: s("h\x1b"), Message: s("m\x1b\r\n")}, false)
	if strings.ContainsAny(line, "\x1b\r") || strings.Count(line, `\x1b`) != 4 {
		t.Errorf("line = %q", line)
	}
	if line = textLine(query.ResultEvent{Raw: "r\x1b"}, false); !strings.HasSuffix(line, ` r\x1b`+"\n") {
		t.Errorf("raw line = %q", line)
	}
	if line = textLine(query.ResultEvent{Level: s("error"), Message: s("m")}, true); !strings.Contains(line, "ERROR\x1b[0m") {
		t.Errorf("colored line = %q", line)
	}
}
