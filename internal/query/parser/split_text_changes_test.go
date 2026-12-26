package parser

import (
	"reflect"
	"testing"
)

// The saved queries #143's startup check names: a free-text term with
// a `"` or a `\`, wherever the body holds it.
func TestSplitTextTerms(t *testing.T) {
	for _, c := range []struct {
		name, body string
		want       []string
	}{
		{"plain words", `{"q":"connection refused"}`, nil},
		{"a phrase", `{"q":"\"connection refused\" service:api"}`, nil},
		{"a quote inside a phrase", `{"q":"\"message\\\":\\\"Conn\""}`, []string{`message":"Conn`}},
		{"a backslash in a phrase", `{"q":"\"line one\\\\nline two\""}`, []string{`line one\nline two`}},
		{"raw search", `{"search":"\"a\\\"b\" plain"}`, []string{`a"b`}},
		{"nested under NOT", `{"q":"-\"C:\\\\temp\""}`, []string{`C:\temp`}},
		{"a search leaf in the filter", `{"filter":{"field":"","op":"search","value":"\"say \\\"hi\\\"\""}}`, []string{`say "hi"`}},
		{"a search leaf in filters", `{"filters":[{"field":"level","op":"eq","value":"error"},{"field":"","op":"search","value":"\"a\\\\b\""}]}`, []string{`a\b`}},
		{"a wildcard across the edge", `{"q":"message*refused level**refused plain"}`, []string{`message*refused`, `level**refused`}},
		{"a one-character wildcard", `{"q":"?Connection"}`, []string{`?Connection`}},
		{"stars only at the ends", `{"q":"*refused* conn*"}`, nil},
		{"an escaped star and a star at the end", `{"q":"a\\*b*"}`, nil},
		{"an escaped backslash in a wildcard word", `{"q":"a\\\\b*"}`, []string{`a\\b*`}},
		{"the escaped spelling without its backslash", `{"q":"u001b U001B u00zz"}`, []string{`u001b`, `U001B`}},
		{"a field filter with a quote", `{"filter":{"field":"service","op":"eq","value":"a\"b"}}`, nil},
		{"not json", `{`, nil},
		{"empty", `{}`, nil},
	} {
		if got := SplitTextTerms(c.body); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}
