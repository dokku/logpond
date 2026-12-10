package fieldpath

import (
	"reflect"
	"strings"
	"testing"
)

func bare(keys ...string) Path {
	p := make(Path, len(keys))
	for i, k := range keys {
		p[i] = Segment{Key: k}
	}
	return p
}

func TestParse_Valid(t *testing.T) {
	cases := []struct {
		in   string
		want Path
	}{
		{`meta.level`, bare("meta", "level")},
		{`@timestamp`, bare("@timestamp")},
		{`"app.kubernetes.io/name"`, Path{{Key: "app.kubernetes.io/name", Quoted: true}}},
		{`label."com.dokku.app-name"`, Path{{Key: "label"}, {Key: "com.dokku.app-name", Quoted: true}}},
		{`kubernetes.labels."app.kubernetes.io/name"`, Path{{Key: "kubernetes"}, {Key: "labels"}, {Key: "app.kubernetes.io/name", Quoted: true}}},
		{`"say \"hi\"".x`, Path{{Key: `say "hi"`, Quoted: true}, {Key: "x"}}},
		{`"back\\slash"`, Path{{Key: `back\slash`, Quoted: true}}},
		{`items.0.id`, bare("items", "0", "id")},
		{`a."".b`, Path{{Key: "a"}, {Key: "", Quoted: true}, {Key: "b"}}},
		{`""`, Path{{Key: "", Quoted: true}}},
		{`a.""`, Path{{Key: "a"}, {Key: "", Quoted: true}}},
		{`a."b"`, Path{{Key: "a"}, {Key: "b", Quoted: true}}},
		{`"a".b`, Path{{Key: "a", Quoted: true}, {Key: "b"}}},
		{`foo"bar`, bare(`foo"bar`)},
		{`foo"a.b"`, bare(`foo"a`, `b"`)},
		{`a\b`, bare(`a\b`)},
		{` spaced . keys `, bare(" spaced ", " keys ")},
	}
	for _, c := range cases {
		got, err := Parse(c.in)
		if err != nil {
			t.Errorf("Parse(%s): %v", c.in, err)
			continue
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("Parse(%s) = %#v; want %#v", c.in, got, c.want)
		}
	}
}

func TestParse_Invalid(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{``, `empty path`},
		{`"abc`, "path `\"abc`: unterminated quoted segment starting at byte 1"},
		{`"a\`, "path `\"a\\`: unterminated quoted segment starting at byte 1"},
		{`label."com.dokku`, "path `label.\"com.dokku`: unterminated quoted segment starting at byte 7"},
		{`"a"b`, "path `\"a\"b`: unexpected \"b\" at byte 4 after a quoted segment; expected \".\" or the end of the path"},
		{`"a\nb"`, "path `\"a\\nb\"`: invalid escape \\n at byte 3; only \\\" and \\\\ are allowed in a quoted segment"},
		{`a..b`, "path `a..b`: empty segment at byte 3; write an empty key as \"\""},
		{`.a`, "path `.a`: empty segment at byte 1; write an empty key as \"\""},
		{`a.`, "path `a.`: empty segment at the end; write an empty key as \"\""},
		{`"a"..b`, "path `\"a\"..b`: empty segment at byte 5; write an empty key as \"\""},
		{`"a".`, "path `\"a\".`: empty segment at the end; write an empty key as \"\""},
		// Paths that would garble a one-line error are Go-quoted.
		{"a`b..c", "path \"a`b..c\": empty segment at byte 5; write an empty key as \"\""},
		{"a\nb..c", `path "a\nb..c": empty segment at byte 5; write an empty key as ""`},
		{"\"a\\\xff\"", `path "\"a\\\xff\"": invalid escape "\\\xff" at byte 3; only \" and \\ are allowed in a quoted segment`},
		{"\"a\\\tb\"", `path "\"a\\\tb\"": invalid escape "\\\t" at byte 3; only \" and \\ are allowed in a quoted segment`},
	}
	for _, c := range cases {
		got, err := Parse(c.in)
		if err == nil {
			t.Errorf("Parse(%s) = %#v; want error %q", c.in, got, c.want)
			continue
		}
		if err.Error() != c.want {
			t.Errorf("Parse(%s) error:\n got %s\nwant %s", c.in, err.Error(), c.want)
		}
	}
}

// TestParse_BarePathsMatchSplit pins backwards compatibility: a path
// with no empty segment and no segment starting with a quote parses
// to exactly what strings.Split gave before quoting existed.
func TestParse_BarePathsMatchSplit(t *testing.T) {
	paths := []string{
		"timestamp", "ts", "time", "@timestamp", "level", "severity",
		"message", "msg", "service", "app", "host", "hostname",
		"meta.level", "kubernetes.labels.app", "kubernetes.container_name",
		"label.com.dokku.app-name", "items.0.id", `foo"bar`, `a\b`, "x y.z",
	}
	for _, p := range paths {
		assertMatchesSplit(t, p)
	}
}

func assertMatchesSplit(t *testing.T, p string) {
	t.Helper()
	got, err := Parse(p)
	if err != nil {
		t.Fatalf("Parse(%s): %v", p, err)
	}
	want := bare(strings.Split(p, ".")...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Parse(%s) = %#v; want %#v", p, got, want)
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{
		"", "a", "a.b", `"a.b"`, `a."b.c".d`, `"a\"b"`, `"a\\"`, `"`, `\`,
		"a..b", `"a"b`, `foo"a.b"`, `""`, `"\x"`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		p, err := Parse(s)
		if err != nil {
			return
		}
		if len(p) == 0 {
			t.Fatalf("Parse(%q) returned no segments and no error", s)
		}
		hasQuoteStart := false
		for _, seg := range strings.Split(s, ".") {
			if seg == "" || strings.HasPrefix(seg, `"`) {
				hasQuoteStart = true
				break
			}
		}
		if !hasQuoteStart {
			assertMatchesSplit(t, s)
		}
	})
}
