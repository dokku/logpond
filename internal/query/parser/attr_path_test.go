package parser

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/query"
)

// #224: attribute paths take #196's quoted segments, so a key holding
// dots can be searched, and fields hold the canonical path.

func leafFields(t *testing.T, n query.Node) []string {
	t.Helper()
	var out []string
	var walk func(query.Node)
	walk = func(n query.Node) {
		switch x := n.(type) {
		case query.Group:
			for _, c := range x.Children {
				walk(c)
			}
		case query.Leaf:
			out = append(out, x.Field)
		}
	}
	walk(n)
	return out
}

func TestParse_QuotedAttributePaths(t *testing.T) {
	cases := []struct {
		in     string
		fields []string
		search string
	}{
		{`@label."com.dokku.process-type":web`, []string{`attributes.label."com.dokku.process-type"`}, ""},
		{`@label."app.kubernetes.io/name":api`, []string{`attributes.label."app.kubernetes.io/name"`}, ""},
		{`@label."com.dokku.process-type"`, []string{`attributes.label."com.dokku.process-type"`}, ""},
		{`@a."b".c:x`, []string{"attributes.a.b.c"}, ""},
		{`@a."b"."c":x`, []string{"attributes.a.b.c"}, ""},
		{`@"a":x`, []string{"attributes.a"}, ""},
		{`@"has space":x`, []string{`attributes."has space"`}, ""},
		{`@"q\"k":x`, []string{`attributes."q\"k"`}, ""},
		{`@a."**":x`, []string{`attributes.a."**"`}, ""},
		{`@foo*:x`, []string{`attributes."foo*"`}, ""},
		{`@label."com.dokku.process-type":[1 TO 5]`, []string{`attributes.label."com.dokku.process-type"`, `attributes.label."com.dokku.process-type"`}, ""},
		{`@label."com.dokku.process-type":(web OR worker)`, []string{`attributes.label."com.dokku.process-type"`}, ""},
		{`-@label."com.dokku.process-type":web`, []string{`attributes.label."com.dokku.process-type"`}, ""},
		{`(@label."a.b":x)`, []string{`attributes.label."a.b"`}, ""},
		// A bare path keeps its meaning: every dot splits.
		{"@app.kubernetes.io/name:api", []string{"attributes.app.kubernetes.io/name"}, ""},
		{"@café:crème", []string{"attributes.café"}, ""},
		// A quote in the middle of a bare run ends the path, as before.
		{`@foo"bar"`, []string{"attributes.foo"}, "bar"},
		// A space after @ keeps today's tokenizing.
		{"@ user.id:42", []string{"attributes.user.id"}, ""},
	}
	for _, c := range cases {
		res, err := Parse(c.in)
		if err != nil {
			t.Errorf("Parse(%s): %v", c.in, err)
			continue
		}
		if got := leafFields(t, res.Filter); !reflect.DeepEqual(got, c.fields) {
			t.Errorf("Parse(%s) fields = %q; want %q", c.in, got, c.fields)
		}
		if res.Search != c.search {
			t.Errorf("Parse(%s) search = %q; want %q", c.in, res.Search, c.search)
		}
	}
}

func TestParse_QuotedAttributePathErrors(t *testing.T) {
	cases := map[string]string{
		`@a."b"c:x`:  `expected "." or the end of the attribute path after a quoted segment`,
		`@a."b:x`:    "unclosed quoted segment in an attribute path",
		`@a."b\x":y`: `invalid escape \x`,
		"@a.*":       "key * at byte 3 can't be searched",
		"@*":         "key * at byte 1 can't be searched",
		"@a.*:*":     "key * at byte 3 can't be searched",
		`@a."*":x`:   "key * at byte 3 can't be searched",
		"@a..b":      "an empty key can't be searched",
		"@a.:x":      "an empty key can't be searched",
		`@a."":x`:    "an empty key can't be searched",
		`@a\*:x`:     "an attribute path can't hold a backslash",
	}
	for in, want := range cases {
		_, err := Parse(in)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%s) = %v; want an error with %q", in, err, want)
		}
	}
}

func TestParse_QuotedPathLeafJSON(t *testing.T) {
	res, err := Parse(`@label."com.dokku.process-type":web`)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(res.Filter)
	want := `{"op":"and","children":[{"field":"attributes.label.\"com.dokku.process-type\"","op":"eq","value":"web"}]}`
	if string(b) != want {
		t.Errorf("tree = %s; want %s", b, want)
	}
}

func TestAttrFieldBefore(t *testing.T) {
	cases := []struct {
		s    string
		want string
		ok   bool
	}{
		{`@label."com.dokku.process-type"`, `attributes.label."com.dokku.process-type"`, true},
		{`service:api @label."app.kubernetes.io/name"`, `attributes.label."app.kubernetes.io/name"`, true},
		{`@a."x@y"`, `attributes.a."x@y"`, true},
		{"@user.id", "attributes.user.id", true},
		{`@"a"."b"`, "attributes.a.b", true},
		{"@a.*", "", false},
		{"status", "", false},
		{`@a."b`, "", false},
	}
	for _, c := range cases {
		got, ok := AttrFieldBefore(c.s, len(c.s))
		if got != c.want || ok != c.ok {
			t.Errorf("AttrFieldBefore(%s) = %q, %v; want %q, %v", c.s, got, ok, c.want, c.ok)
		}
	}
}

// FuzzQueryPath checks that any key list's canonical path reads back
// through the search bar as the same field, and that fieldpath.Next
// walks the same keys ParseQuery gives.
func FuzzQueryPath(f *testing.F) {
	f.Add("label", "com.dokku.process-type", "")
	f.Add("app.kubernetes.io/name", "q\"k", "bs\\k")
	f.Add("café", "é", "**")
	f.Add("a b", "x[0]", "it's")
	f.Fuzz(func(t *testing.T, a, b, c string) {
		var keys []string
		for _, k := range []string{a, b, c} {
			if k == "" {
				continue
			}
			keys = append(keys, k)
		}
		if len(keys) == 0 {
			return
		}
		for _, k := range keys {
			if k == "*" || !utf8.ValidString(k) || strings.IndexByte(k, 0) >= 0 {
				return // refused by ParseQuery
			}
		}
		path := fieldpath.QueryPathOf(keys)
		p, err := fieldpath.ParseQuery(path)
		if err != nil {
			t.Fatalf("ParseQuery(%s): %v", path, err)
		}
		if !reflect.DeepEqual(p.Keys(), keys) {
			t.Fatalf("ParseQuery(%s) keys = %q; want %q", path, p.Keys(), keys)
		}
		res, err := Parse("@" + path + ":x")
		if err != nil {
			t.Fatalf("Parse(@%s:x): %v", path, err)
		}
		if got := leafFields(t, res.Filter); len(got) != 1 || got[0] != "attributes."+path {
			t.Fatalf("Parse(@%s:x) fields = %q", path, got)
		}
		var buf [64]byte
		var walked []string
		for rest := path; ; {
			key, n, escaped, next, more := fieldpath.Next(rest, &buf)
			if escaped {
				key = string(buf[:n])
			}
			walked = append(walked, key)
			if !more {
				break
			}
			rest = next
		}
		if !reflect.DeepEqual(walked, keys) {
			t.Fatalf("Next walk of %s = %q; want %q", path, walked, keys)
		}
	})
}
