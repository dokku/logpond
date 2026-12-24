package query

import (
	"strings"
	"testing"
)

// #224: the live-tail matcher walks quoted segments without allocating
// (#142), escaped keys over 32 bytes included.
func TestAttrValue_QuotedPathsNoAllocs(t *testing.T) {
	long := `a"` + strings.Repeat("b", 40)
	attrs := map[string]any{
		"label": map[string]any{"com.dokku.process-type": "web", "app.kubernetes.io/name": "api"},
		long:    map[string]any{"x": "deep"},
		"http":  map[string]any{"status": "500"},
	}
	cases := map[string]any{
		"http.status":                            "500",
		`label."com.dokku.process-type"`:         "web",
		`label."app.kubernetes.io/name"`:         "api",
		`"a\"` + strings.Repeat("b", 40) + `".x`: "deep",
	}
	for path, want := range cases {
		got, ok := attrValue(path, attrs)
		if !ok || got != want {
			t.Errorf("attrValue(%s) = %v, %v; want %v", path, got, ok, want)
		}
		if n := testing.AllocsPerRun(200, func() { _, _ = attrValue(path, attrs) }); n != 0 {
			t.Errorf("attrValue(%s) allocates %v times", path, n)
		}
	}
	if _, ok := attrValue("label.com.dokku.process-type", attrs); ok {
		t.Error("a bare path walked into a dotted key")
	}
}
