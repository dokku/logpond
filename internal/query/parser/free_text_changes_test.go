package parser

import (
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/query"
)

func TestFreeTextChanges(t *testing.T) {
	t.Parallel()
	cases := []struct {
		q, search string
		want      []string
	}{
		{"", "", nil},
		{"timeout", "", nil},
		{`"connection refused"`, "", nil},
		{"service:api level:error", "", nil},
		{"", "connection refused", []string{"terms"}},
		{"connection refused", "", []string{"terms"}},
		{"timeout", "refused", []string{"terms"}},
		{"timeout timeout", "", []string{"terms"}},
		{`" error "`, "", []string{"padded phrase"}},
		{"-timeout", "", []string{"nested term"}},
		{"level:error OR refused", "", []string{"nested term"}},
		{"err*", "", []string{"wildcard"}},
		{"-err*", "", []string{"nested term", "wildcard"}},
		{"", "err*", []string{"wildcard"}},
		{"", `"timeout"`, []string{"search syntax"}},
		{"", `a\*b`, []string{"search syntax"}},
		{"", "OR", nil},
		{"", "-foo", nil},
		{`C:\temp`, "", []string{"no longer parses"}},
		// A word of only stars was the literal `*` and now matches all.
		{"*", "", []string{"wildcard"}},
		{"error *", "", []string{"wildcard"}},
		{"service:api *", "", []string{"wildcard"}},
		{"service:api **", "", []string{"wildcard"}},
		{"(* OR foo)", "", []string{"wildcard", "nested term"}},
		{"-*", "", []string{"wildcard", "nested term"}},
		{"", "*", []string{"wildcard"}},
		{"", "error *", []string{"wildcard"}},
		{"", `"a * b"`, []string{"search syntax"}},
		{"", `"a" *`, []string{"search syntax", "wildcard"}},
		{"service:*", "", nil},
		{"@n:[1 TO *]", "", nil},
		// An over-limit wildcard word still parses as stored text.
		{strings.Repeat("?", 400), "", []string{"wildcard"}},
	}
	for _, c := range cases {
		if got := FreeTextChanges(c.q, c.search); !reflect.DeepEqual(got, c.want) {
			t.Errorf("FreeTextChanges(%q, %q) = %q, want %q", c.q, c.search, got, c.want)
		}
	}
}

// Errors the escape and wildcard rules add (#321).
func TestParse_FreeTextErrors(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", query.MaxSearchPositions-1) + "?"
	for _, in := range []string{
		`C:\temp`, `a\b`, `\-foo`, `O\R`, `trailing\`,
		`ser\*vice:api`, `@a\*b:1`, `@a\*b`,
		long + "a", strings.Repeat("?", 400), "\"a\xffb\"",
	} {
		if _, err := Parse(in); err == nil {
			t.Errorf("Parse(%.40q) gave no error", in)
		} else if _, ok := err.(ParseError); !ok {
			t.Errorf("Parse(%.40q) = %T, want ParseError", in, err)
		}
	}
	// At the cap, and quoted past it, are fine.
	for _, in := range []string{long, `"` + long + `a"`, long + "*"} {
		if _, err := Parse(in); err != nil {
			t.Errorf("Parse(%.40q): %v", in, err)
		}
	}
}

// A stored query keeps an over-limit wildcard word, which the search
// bar refuses, so an alert saved before the limits keeps running.
func TestParseStored_OverLimitWildcard(t *testing.T) {
	t.Parallel()
	word := strings.Repeat("?", 400)
	res, err := ParseStored("service:api " + word)
	if err != nil {
		t.Fatalf("ParseStored: %v", err)
	}
	if res.Search != word || res.Filter == nil {
		t.Errorf("ParseStored = %+v", res)
	}
	// Other errors stay errors.
	if _, err := ParseStored(`C:\temp`); err == nil {
		t.Error(`ParseStored(C:\temp) gave no error`)
	}
}
