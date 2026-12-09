package ui

import (
	"bytes"
	"os"
	"sort"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/tdewolff/parse/v2"
	"github.com/tdewolff/parse/v2/js"
)

// topLevelNames lists every top-level declaration of a script with its
// kind ("function name", "const name", ...), sorted.
func topLevelNames(t *testing.T, src []byte) []string {
	t.Helper()
	ast, err := js.Parse(parse.NewInputBytes(src), js.Options{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var names []string
	for _, stmt := range ast.BlockStmt.List {
		switch d := stmt.(type) {
		case *js.FuncDecl:
			if d.Name != nil {
				names = append(names, "function "+string(d.Name.Data))
			}
		case *js.ClassDecl:
			if d.Name != nil {
				names = append(names, "class "+string(d.Name.Data))
			}
		case *js.VarDecl:
			for _, el := range d.List {
				if v, ok := el.Binding.(*js.Var); ok {
					names = append(names, d.TokenType.String()+" "+string(v.Data))
				}
			}
		}
	}
	sort.Strings(names)
	return names
}

// TestMinifyBundle_KeepsTopLevelNames minifies the real app.js sources
// and checks every top-level function, class, const, let and var keeps
// its name and kind. Files call each other's top-level helpers, and
// templates reach them through Alpine expressions, so a renamed or
// re-scoped global would break the page without a syntax error.
func TestMinifyBundle_KeepsTopLevelNames(t *testing.T) {
	t.Parallel()
	f := os.DirFS("static")
	for _, b := range assetBundles {
		if b.Ext != ".js" {
			continue
		}
		src, err := buildBundle(f, b)
		if err != nil {
			t.Fatal(err)
		}
		min, err := minifyBundle(b, src)
		if err != nil {
			t.Fatal(err)
		}
		if len(min) >= len(src) {
			t.Errorf("%s: minified %d bytes, source %d", b.Path, len(min), len(src))
		}
		want, got := topLevelNames(t, src), topLevelNames(t, min)
		if len(want) == 0 {
			t.Fatalf("%s: found no top-level declarations in the sources", b.Path)
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: top-level declarations changed\nsource:   %v\nminified: %v", b.Path, want, got)
		}
	}
}

// TestMinifyBundle_CSSKeepsCustomProperties checks that minifying the
// real app.css keeps every custom property and var() reference, which
// the theme switch and the startup token check rely on.
func TestMinifyBundle_CSSKeepsCustomProperties(t *testing.T) {
	t.Parallel()
	f := os.DirFS("static")
	for _, b := range assetBundles {
		if b.Ext != ".css" {
			continue
		}
		src, err := buildBundle(f, b)
		if err != nil {
			t.Fatal(err)
		}
		min, err := minifyBundle(b, src)
		if err != nil {
			t.Fatal(err)
		}
		if len(min) >= len(src) {
			t.Errorf("%s: minified %d bytes, source %d", b.Path, len(min), len(src))
		}
		want := uniqueMatches(customPropPattern.FindAll(src, -1))
		got := uniqueMatches(customPropPattern.FindAll(min, -1))
		if strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("%s: custom properties changed\nsource:   %v\nminified: %v", b.Path, want, got)
		}
	}
}

func uniqueMatches(ms [][]byte) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range ms {
		if s := string(m); !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func TestMinifyBundle_SyntaxErrorFailsStartup(t *testing.T) {
	t.Parallel()
	f := fstest.MapFS{
		"js/00-a.js":      {Data: []byte("function a() {\n")},
		"css/00-base.css": {Data: []byte("a{}\n")},
	}
	_, err := newStaticHandler(f, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "js/app.js") {
		t.Errorf("err = %v, want a minify error naming js/app.js", err)
	}
}

func TestMinifyBundle_StripsCommentsAndWhitespace(t *testing.T) {
	t.Parallel()
	js, err := minifyBundle(assetBundle{Path: "js/app.js", Ext: ".js"}, []byte("// note\nfunction helper(value) {\n  /* block */\n  return value + 1;\n}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(js, []byte("note")) || bytes.Contains(js, []byte("block")) || !bytes.Contains(js, []byte("function helper(")) {
		t.Errorf("minified js = %q", js)
	}
	css, err := minifyBundle(assetBundle{Path: "css/app.css", Ext: ".css"}, []byte("/* note */\n.a {\n  color: var(--accent);\n}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(css), ".a{color:var(--accent)}"; got != want {
		t.Errorf("minified css = %q, want %q", got, want)
	}
}
