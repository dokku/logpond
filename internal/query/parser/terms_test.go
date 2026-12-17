package parser

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/dokku/logpond/internal/query"
)

// Each top-level free-text word is its own term and a quoted string is
// one phrase (#321); words split by predicates are not joined.
func TestParse_FreeTextTerms(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		input      string
		wantSearch string
		wantTerms  []string
		wantFilter string // JSON, "" for none
	}{
		{"two words", `connection refused`, `connection refused`, []string{"connection", "refused"}, ""},
		{"reordered words", `refused connection`, `refused connection`, []string{"refused", "connection"}, ""},
		{"phrase", `"connection refused"`, `"connection refused"`, []string{"connection refused"}, ""},
		{"phrase and word", `"connection refused" timeout`, `"connection refused" timeout`, []string{"connection refused", "timeout"}, ""},
		{"word and phrase", `timeout "connection refused"`, `timeout "connection refused"`, []string{"timeout", "connection refused"}, ""},
		{
			"words split by a predicate", `café service:api naïve`, `café naïve`, []string{"café", "naïve"},
			`{"op":"and","children":[{"field":"service","op":"eq","value":"api"}]}`,
		},
		{
			"phrase between predicates", `service:api "connection refused" level:error timeout`, `"connection refused" timeout`,
			[]string{"connection refused", "timeout"},
			`{"op":"and","children":[{"field":"service","op":"eq","value":"api"},{"field":"level","op":"eq","value":"error"}]}`,
		},
		{"quoted word stays a word", `"timeout"`, `timeout`, []string{"timeout"}, ""},
		{"quoted reserved characters", `"user=alice" "a:b"`, `user=alice a:b`, []string{"user=alice", "a:b"}, ""},
		{"escaped quotes", `"say \"hi\" now"`, `"say \"hi\" now"`, []string{`say "hi" now`}, ""},
		{"escaped quote without space", `"a\"b"`, `"a\"b"`, []string{`a"b`}, ""},
		{"backslash", `"C:\\temp dir"`, `"C:\\temp dir"`, []string{`C:\temp dir`}, ""},
		{"phrase keeps its spaces", `" error "`, `" error "`, []string{" error "}, ""},
		{"blank phrases dropped", `"" "   " timeout`, `timeout`, []string{"timeout"}, ""},
		{"only a blank phrase", `""`, ``, nil, ""},
		{"keywords quoted", `"OR" "and"`, `OR and`, []string{"OR", "and"}, ""},
		{"wildcard words", `err* conn?ction a**b`, `err* conn?ction a**b`, []string{"err*", "conn?ction", "a**b"}, ""},
		{"escaped wildcard", `a\*b`, `"a*b"`, []string{"a*b"}, ""},
		{"escaped wildcard in a wildcard", `a\*b*`, `a\*b*`, []string{`a\*b*`}, ""},
		{"escaped backslash", `a\\b`, `"a\\b"`, []string{`a\b`}, ""},
		{"only stars", `* ** timeout`, `timeout`, []string{"timeout"}, ""},
		{"quoted wildcard stays literal", `"err*"`, `"err*"`, []string{"err*"}, ""},
		{
			"negated phrase is a search leaf", `-"connection refused"`, ``, nil,
			`{"op":"and","children":[{"op":"and","not":true,"children":[{"op":"search","value":"\"connection refused\""}]}]}`,
		},
		{
			"OR of words", `timeout OR refused`, ``, nil,
			`{"op":"and","children":[{"op":"or","children":[{"op":"search","value":"timeout"},{"op":"search","value":"refused"}]}]}`,
		},
		{
			"nested wildcard", `-err*`, ``, nil,
			`{"op":"and","children":[{"op":"and","not":true,"children":[{"op":"search","value":"err*"}]}]}`,
		},
		{
			"nested stars match everything", `level:error OR *`, ``, nil,
			`{"op":"and","children":[{"op":"or","children":[{"field":"level","op":"eq","value":"error"},{"op":"search","value":""}]}]}`,
		},
		{
			"field value escapes", `service:a\*b host:web\** source:x\?y*z`, ``, nil,
			`{"op":"and","children":[{"field":"service","op":"eq","value":"a*b"},{"field":"host","op":"starts_with","value":"web*"},{"field":"source","op":"contains","value":"x?yz"}]}`,
		},
		{
			"field value escaped backslash before a star", `service:a\\*`, ``, nil,
			`{"op":"and","children":[{"field":"service","op":"starts_with","value":"a\\"}]}`,
		},
		{
			"range and list escapes", `service:(a\*, b) @n:[\* TO 5]`, ``, nil,
			`{"op":"and","children":[{"field":"service","op":"in","value":["a*","b"]},{"op":"and","children":[{"field":"attributes.n","op":"gte","value":"*"},{"field":"attributes.n","op":"lte","value":5}]}]}`,
		},
		{
			"negated word is a search leaf", `timeout -refused`, `timeout`, []string{"timeout"},
			`{"op":"and","children":[{"op":"and","not":true,"children":[{"op":"search","value":"refused"}]}]}`,
		},
		{
			"words in a group are search leaves", `service:api (connection refused)`, ``, nil,
			`{"op":"and","children":[{"field":"service","op":"eq","value":"api"},{"op":"and","children":[{"op":"search","value":"connection"},{"op":"search","value":"refused"}]}]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res, err := Parse(tc.input)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.input, err)
			}
			if res.Search != tc.wantSearch {
				t.Errorf("Search = %q, want %q", res.Search, tc.wantSearch)
			}
			var texts []string
			for _, st := range query.SearchTerms(res.Search) {
				texts = append(texts, st.Text)
			}
			if !reflect.DeepEqual(texts, tc.wantTerms) {
				t.Errorf("SearchTerms(%q) = %q, want %q", res.Search, texts, tc.wantTerms)
			}
			var got string
			if res.Filter != nil {
				b, err := json.Marshal(res.Filter)
				if err != nil {
					t.Fatal(err)
				}
				got = string(b)
			}
			if got != "" || tc.wantFilter != "" {
				var g, w any
				_ = json.Unmarshal([]byte(got), &g)
				_ = json.Unmarshal([]byte(tc.wantFilter), &w)
				if !reflect.DeepEqual(g, w) {
					t.Errorf("filter = %s, want %s", got, tc.wantFilter)
				}
			}
		})
	}
}

// The parser's search, read back as query text, gives the same search:
// what the filter tree editor and a saved query rely on (#321).
func TestParse_SearchReparses(t *testing.T) {
	t.Parallel()
	for _, in := range []string{
		`connection refused`, `"connection refused" timeout`, `"say \"hi\" now"`, `"C:\\temp dir"`, `café naïve`, `"a\"b"`,
		`err* a\*b* "a*b" a\\b*`, `x**y "a?" conn?ction`,
	} {
		res, err := Parse(in)
		if err != nil {
			t.Fatal(err)
		}
		again, err := Parse(res.Search)
		if err != nil {
			t.Fatalf("Parse(%q): %v", res.Search, err)
		}
		if again.Search != res.Search {
			t.Errorf("%q: search %q parses back to %q", in, res.Search, again.Search)
		}
	}
}
