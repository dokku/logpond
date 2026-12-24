package fieldpath

import (
	"reflect"
	"strings"
	"testing"
)

func TestQueryString(t *testing.T) {
	cases := map[string]string{
		"http.status_code":               "http.status_code",
		`"http".status_code`:             "http.status_code",
		`"a"."b"`:                        "a.b",
		`items."0"`:                      "items.0",
		`label."com.dokku.process-type"`: `label."com.dokku.process-type"`,
		`label."app.kubernetes.io/name"`: `label."app.kubernetes.io/name"`,
		"app.kubernetes.io/name":         "app.kubernetes.io/name",
		"café.naïve":                     "café.naïve",
		"x-request-id.+plus./slash._u":   "x-request-id.+plus./slash._u",
		"has space":                      `"has space"`,
		"foo*":                           `"foo*"`,
		"what?":                          `"what?"`,
		`"q\"k"`:                         `"q\"k"`,
		`"bs\\k"`:                        `"bs\\k"`,
		`"**"`:                           `"**"`,
		`"x[0]"`:                         `"x[0]"`,
		`"it's"`:                         `"it's"`,
		"\"́x\"":                         "\"́x\"", // a mark can't start a word
		"é":                             "é",
		`"emoji 🙂"`:                      `"emoji 🙂"`,
		`"tab	k"`:                        `"tab	k"`,
		`"') OR 1=1 --"`:                 `"') OR 1=1 --"`,
		`"a\"b".c."d.e"`:                 `"a\"b".c."d.e"`,
	}
	for in, want := range cases {
		p, err := ParseQuery(in)
		if err != nil {
			t.Errorf("ParseQuery(%s): %v", in, err)
			continue
		}
		got := p.QueryString()
		if got != want {
			t.Errorf("QueryString(%s) = %s; want %s", in, got, want)
			continue
		}
		// The canonical form reads back as the same keys.
		back, err := ParseQuery(got)
		if err != nil || !reflect.DeepEqual(back.Keys(), p.Keys()) {
			t.Errorf("ParseQuery(%s) = %v, %v; want keys %q", got, back.Keys(), err, p.Keys())
		}
	}
}

func TestQueryPathOf(t *testing.T) {
	if got := QueryPathOf([]string{"label", "com.dokku.process-type"}); got != `label."com.dokku.process-type"` {
		t.Errorf("QueryPathOf = %s", got)
	}
	if got := QueryPathOf([]string{"http", "status_code"}); got != "http.status_code" {
		t.Errorf("QueryPathOf = %s", got)
	}
}

func TestParseQuery_Refused(t *testing.T) {
	cases := map[string]string{
		"a.*":       "key * at byte 3 can't be searched",
		"*":         "key * at byte 1 can't be searched",
		`a."*"`:     "key * at byte 3 can't be searched",
		"a..b":      "empty segment at byte 3; an empty key can't be searched",
		"a.":        "empty segment at the end; an empty key can't be searched",
		`a.""`:      "empty key at byte 3; an empty key can't be searched",
		`foo"bar"`:  `unexpected " at byte 4 inside a segment; quote the whole segment`,
		"a[0]":      `unexpected "[" at byte 2; array elements can't be searched, so quote the key if it holds brackets: "a[0]"`,
		"items.x]":  `unexpected "]" at byte 8`,
		"a\x00b":    "NUL byte in the segment at byte 1",
		"\"a\x00\"": "NUL byte in the segment at byte 1",
		"a\xffb":    "not valid UTF-8",
		`a."b"c`:    `unexpected "c" at byte 6 after a quoted segment`,
		`a."b`:      "unterminated quoted segment",
	}
	for in, want := range cases {
		_, err := ParseQuery(in)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseQuery(%q) = %v; want an error with %q", in, err, want)
		}
	}
	// Extraction paths keep accepting what queries refuse.
	for _, in := range []string{"a.*", `a.""`, "a[0]"} {
		if _, err := Parse(in); err != nil {
			t.Errorf("Parse(%q) = %v; want nil", in, err)
		}
	}
}

func TestJSONPath(t *testing.T) {
	cases := map[string]string{
		"http.status_code":               "$.http.status_code",
		"x-request-id.2fa":               "$.x-request-id.2fa",
		`label."com.dokku.process-type"`: `$.label."com.dokku.process-type"`,
		`label."app.kubernetes.io/name"`: `$.label."app.kubernetes.io/name"`,
		"app.kubernetes.io/name":         `$.app.kubernetes."io/name"`,
		`"q\"k"`:                         `$."q\"k"`,
		`"bs\\k"`:                        `$."bs\\k"`,
		`"it's"`:                         `$."it's"`,
		`"**"`:                           `$."**"`,
		"café":                           `$."café"`,
		"items.0":                        "$.items.0",
	}
	for in, want := range cases {
		p, err := ParseQuery(in)
		if err != nil {
			t.Fatalf("ParseQuery(%s): %v", in, err)
		}
		got, err := p.JSONPath()
		if err != nil || got != want {
			t.Errorf("JSONPath(%s) = %s, %v; want %s", in, got, err, want)
		}
	}
	for _, p := range []Path{{{Key: "a"}, {Key: "*"}}, {{Key: ""}}} {
		if _, err := p.JSONPath(); err == nil {
			t.Errorf("JSONPath(%#v) = nil error", p)
		}
	}
}

// walkNext reads every key of path with Next.
func walkNext(path string) []string {
	var buf [64]byte
	var keys []string
	for rest := path; ; {
		key, n, escaped, next, more := Next(rest, &buf)
		if escaped {
			key = string(buf[:n])
		}
		keys = append(keys, key)
		if !more {
			return keys
		}
		rest = next
	}
}

func TestNext(t *testing.T) {
	long := strings.Repeat("k\\\"", 40) // 80 key bytes with escapes, past the buffer
	for _, in := range []string{
		"a", "a.b.c", `label."com.dokku.process-type"`, `"a\"b".c."d.e"`, `"bs\\k"`,
		`"` + strings.Repeat("x", 40) + `\"` + strings.Repeat("y", 10) + `"`, `"` + long + `".z`, `"plain quoted".x`,
	} {
		p, err := ParseQuery(in)
		if err != nil {
			t.Fatalf("ParseQuery(%s): %v", in, err)
		}
		if got := walkNext(in); !reflect.DeepEqual(got, p.Keys()) {
			t.Errorf("Next walk of %s = %q; want %q", in, got, p.Keys())
		}
	}
}

func TestNext_NoAllocs(t *testing.T) {
	m := map[string]any{"a\"" + strings.Repeat("b", 40): 1, "label": map[string]any{"com.dokku.process-type": "web"}}
	for _, path := range []string{"label.x", `label."com.dokku.process-type"`, `"a\"` + strings.Repeat("b", 40) + `"`} {
		allocs := testing.AllocsPerRun(100, func() {
			var buf [64]byte
			var cur any = m
			for rest := path; ; {
				key, n, escaped, next, more := Next(rest, &buf)
				mm, _ := cur.(map[string]any)
				if escaped {
					cur = mm[string(buf[:n])]
				} else {
					cur = mm[key]
				}
				if !more {
					break
				}
				rest = next
			}
		})
		if allocs != 0 {
			t.Errorf("walking %s allocates %v times", path, allocs)
		}
	}
}

func TestBareQuerySegmentIsOneWord(t *testing.T) {
	// Every byte IsWordByte takes, except . * ? (which QueryString quotes),
	// writes bare.
	for c := byte(0); c < 0x80; c++ {
		want := IsWordByte(c) && c != '.' && c != '*' && c != '?'
		if got := bareQuerySegment(string([]byte{'a', c})); got != want {
			t.Errorf("bareQuerySegment(a%q) = %v; want %v", c, got, want)
		}
	}
}
