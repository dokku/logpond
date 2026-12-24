package facets

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/config"
)

// #224: facet fields take quoted segments and are stored canonical; a
// stored or config facet whose field can't be searched loads with a
// warning instead of failing anything.

func TestFacets224_LoadCanonicalizesAndWarns(t *testing.T) {
	cat := newCatalog(t)
	insert185(t, cat, "proc", `attributes."label"."com.dokku.process-type"`, 0, "string")
	insert185(t, cat, "star", "attributes.a.*", 0, "string")
	insert185(t, cat, "gap", "attributes.a..b", 0, "string")
	insert185(t, cat, "arr", "attributes.items[0].name", 0, "string")
	insert185(t, cat, "typo", "user.id", 0, "string")
	reg := load185(t, cat,
		config.CustomFacet{Name: "k8s", Field: `attributes.label."app.kubernetes.io/name"`},
		config.CustomFacet{Name: "cfgbad", Field: "attributes.x.*"},
	)
	for name, want := range map[string]string{
		"proc": `attributes.label."com.dokku.process-type"`,
		"k8s":  `attributes.label."app.kubernetes.io/name"`,
		"star": "attributes.a.*",
		"typo": "user.id",
	} {
		d, ok := reg.Get(name)
		if !ok || d.Field != want {
			t.Errorf("%s field = %q (%v), want %q", name, d.Field, ok, want)
		}
	}
	w := reg.Warnings()
	for _, name := range []string{"star", "gap", "arr", "typo", "cfgbad"} {
		found := slices.ContainsFunc(w, func(s string) bool {
			return strings.HasPrefix(s, `facet "`+name+`" can't be searched`) && strings.HasSuffix(s, "it is shown as unavailable")
		})
		if !found {
			t.Errorf("no load warning for %s in %q", name, w)
		}
	}
	for _, name := range []string{"proc", "k8s"} {
		for _, s := range w {
			if strings.Contains(s, `"`+name+`"`) {
				t.Errorf("unexpected warning for %s: %s", name, s)
			}
		}
	}
	// Deleting the facet drops its warning.
	if _, err := reg.DeleteUI(context.Background(), "star"); err != nil {
		t.Fatal(err)
	}
	for _, s := range reg.Warnings() {
		if strings.Contains(s, `"star"`) {
			t.Errorf("warning kept after delete: %s", s)
		}
	}
}

func TestFacets224_CreateValidatesField(t *testing.T) {
	cat := newCatalog(t)
	reg := load185(t, cat)
	d, err := reg.CreateUI(context.Background(), CreateInput{Name: "proc", Field: `attributes.label."com.dokku.process-type"`})
	if err != nil || d.Field != `attributes.label."com.dokku.process-type"` {
		t.Fatalf("create = %+v, %v", d, err)
	}
	d, err = reg.CreateUI(context.Background(), CreateInput{Name: "proc2", Field: `attributes."http".status`})
	if err != nil || d.Field != "attributes.http.status" {
		t.Fatalf("create = %+v, %v", d, err)
	}
	for _, bad := range []string{"attributes.a.*", "attributes.a..b", "attributes.items[0]", "status", "@user.id"} {
		_, err := reg.CreateUI(context.Background(), CreateInput{Name: "bad", Field: bad})
		var fe *FieldError
		if !errors.Is(err, ErrInvalid) || !errors.As(err, &fe) || fe.Field != "field" {
			t.Errorf("create with %s: err = %v, want a field error", bad, err)
		}
	}
	_, err = reg.CreateUI(context.Background(), CreateInput{Name: "m", Field: "message"})
	var fe *FieldError
	if !errors.As(err, &fe) || fe.Message != unsupportedMessage {
		t.Errorf("message facet: %v, want %q", err, unsupportedMessage)
	}
}

// A config reload that adds a facet whose field can't be searched warns,
// and one that removes it drops the warning.
func TestFacets224_ReloadWarns(t *testing.T) {
	cat := newCatalog(t)
	reg := load185(t, cat, config.CustomFacet{Name: "ok", Field: "attributes.http.status"})
	if w := reg.Warnings(); len(w) != 0 {
		t.Fatalf("warnings before reload: %q", w)
	}
	warned := func() bool {
		return slices.ContainsFunc(reg.Warnings(), func(s string) bool { return strings.HasPrefix(s, `facet "added" can't be searched`) })
	}
	cfg := config.Defaults()
	cfg.Facets.Custom = []config.CustomFacet{{Name: "ok", Field: "attributes.http.status"}, {Name: "added", Field: "attributes.x.*"}}
	if err := reg.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	if !warned() {
		t.Errorf("no warning after the reload: %q", reg.Warnings())
	}
	cfg.Facets.Custom = cfg.Facets.Custom[:1]
	if err := reg.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	if warned() {
		t.Errorf("warning kept after the facet left the config: %q", reg.Warnings())
	}
}
