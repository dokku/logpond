package facets

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
)

// insert185 stores a UI facet row directly, so a test can set up a cap
// over 1000 or a row that a config facet hides.
func insert185(t *testing.T, cat *catalog.Catalog, name, field string, cap int64, valueType string) {
	t.Helper()
	row := catalog.CustomFacet{Name: name, Field: field, ValueType: valueType, Source: catalog.CustomFacetSourceUI,
		DisplayLabel: sql.NullString{String: "UI " + name, Valid: true}}
	if cap > 0 {
		row.CardinalityCap = sql.NullInt64{Int64: cap, Valid: true}
	}
	if err := cat.InsertCustomFacet(context.Background(), row); err != nil {
		t.Fatal(err)
	}
}

func load185(t *testing.T, cat *catalog.Catalog, custom ...config.CustomFacet) *Registry {
	t.Helper()
	cfg := config.Defaults()
	cfg.Facets.Custom = custom
	reg := New(Options{Catalog: cat})
	if err := reg.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	return reg
}

// The cap range is the same in config and here.
func TestFacets185_CapRangeMatchesConfig(t *testing.T) {
	if config.MaxFacetCap != MaxBuiltinCap {
		t.Errorf("config.MaxFacetCap = %d, MaxBuiltinCap = %d", config.MaxFacetCap, MaxBuiltinCap)
	}
}

func TestFacets185_HiddenByConfig(t *testing.T) {
	cat := newCatalog(t)
	insert185(t, cat, "rid", "attributes.rid", 5000, "number")
	reg := load185(t, cat, config.CustomFacet{Name: "rid", Field: "attributes.request_id"})

	d, _ := reg.Get("rid")
	if d.Source != SourceConfig || !d.UIHidden() {
		t.Fatalf("rid = %+v", d)
	}
	h := d.HiddenUI
	if h.Field != "attributes.rid" || h.DisplayLabel != "UI rid" || h.CardinalityCap != MaxBuiltinCap || h.ValueType != "number" {
		t.Errorf("hidden = %+v", *h)
	}
	w := reg.Warnings()
	if !slices.Contains(w, hiddenUIWarning("rid", KindCustom)) || !slices.Contains(w, overCapWarning("rid", 5000)) {
		t.Errorf("warnings = %v", w)
	}

	// Config drops the facet: the UI one is back, nothing hidden.
	reg2 := load185(t, cat)
	d2, _ := reg2.Get("rid")
	if d2.Source != SourceUI || d2.UIHidden() || d2.CardinalityCap != MaxBuiltinCap {
		t.Errorf("after config removed: %+v", d2)
	}
}

// A UI row a built-in hides (old data) only warns.
func TestFacets185_HiddenByBuiltinOnlyWarns(t *testing.T) {
	cat := newCatalog(t)
	insert185(t, cat, "level", "attributes.level", 0, "string")
	reg := load185(t, cat)
	if d, _ := reg.Get("level"); d.HiddenUI != nil {
		t.Errorf("level = %+v", d)
	}
	if !slices.Contains(reg.Warnings(), hiddenUIWarning("level", KindBuiltin)) {
		t.Errorf("warnings = %v", reg.Warnings())
	}
}

// A stored cap over 1000 is used as 1000, also after a label-only edit.
func TestFacets185_StoredCapOverMaxClamped(t *testing.T) {
	cat := newCatalog(t)
	insert185(t, cat, "rid", "attributes.rid", 5000, "string")
	reg := load185(t, cat)
	if d, _ := reg.Get("rid"); d.CardinalityCap != MaxBuiltinCap {
		t.Fatalf("loaded cap = %d", d.CardinalityCap)
	}
	if !slices.Contains(reg.Warnings(), overCapWarning("rid", 5000)) {
		t.Errorf("warnings = %v", reg.Warnings())
	}
	label := "Request"
	d, err := reg.UpdateUI(context.Background(), "rid", PatchInput{DisplayLabel: &label})
	if err != nil || d.CardinalityCap != MaxBuiltinCap {
		t.Errorf("after label edit: %+v %v", d, err)
	}
}

// The over-cap warning goes once the cap is set again or the facet is
// deleted, and a row a built-in hides gets none (it isn't used).
func TestFacets185_OverCapWarningLifetime(t *testing.T) {
	cat := newCatalog(t)
	ctx := context.Background()
	insert185(t, cat, "a", "attributes.a", 5000, "string")
	insert185(t, cat, "b", "attributes.b", 6000, "string")
	insert185(t, cat, "level", "attributes.level", 7000, "string")
	reg := load185(t, cat)
	w := reg.Warnings()
	if !slices.Contains(w, overCapWarning("a", 5000)) || !slices.Contains(w, overCapWarning("b", 6000)) || slices.Contains(w, overCapWarning("level", 7000)) {
		t.Fatalf("warnings = %v", w)
	}
	c := 20
	if _, err := reg.UpdateUI(ctx, "a", PatchInput{CardinalityCap: &c}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.DeleteUI(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	for _, x := range reg.Warnings() {
		if x == overCapWarning("a", 5000) || x == overCapWarning("b", 6000) {
			t.Errorf("warning kept: %q", x)
		}
	}
}

func TestFacets185_WriteCapRange(t *testing.T) {
	cat := newCatalog(t)
	reg := load185(t, cat)
	ctx := context.Background()
	for _, c := range []int{-1, 1001} {
		_, err := reg.CreateUI(ctx, CreateInput{Name: "x", Field: "attributes.x", CardinalityCap: c})
		var fe *FieldError
		if !errors.As(err, &fe) || fe.Field != "cardinality_cap" || !errors.Is(err, ErrInvalid) {
			t.Errorf("create %d: %v", c, err)
		}
	}
	if _, err := reg.CreateUI(ctx, CreateInput{Name: "x", Field: "attributes.x", CardinalityCap: 1000}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []int{-1, 1001} {
		c := c
		_, err := reg.UpdateUI(ctx, "x", PatchInput{CardinalityCap: &c})
		var fe *FieldError
		if !errors.As(err, &fe) || fe.Field != "cardinality_cap" || !errors.Is(err, ErrInvalid) {
			t.Errorf("update %d: %v", c, err)
		}
	}
}

func TestFacets185_DeleteHiddenUIFacet(t *testing.T) {
	cat := newCatalog(t)
	ctx := context.Background()
	insert185(t, cat, "rid", "attributes.rid", 5000, "number")
	reg := load185(t, cat, config.CustomFacet{Name: "rid", Field: "attributes.request_id"}, config.CustomFacet{Name: "plain", Field: "attributes.plain"})
	before := reg.List()

	deleted, err := reg.DeleteUI(ctx, "rid")
	if err != nil {
		t.Fatal(err)
	}
	if deleted.Field != "attributes.rid" || deleted.Source != SourceUI || deleted.Kind != KindCustom || deleted.ValueType != "number" || deleted.CardinalityCap != MaxBuiltinCap {
		t.Errorf("deleted = %+v", deleted)
	}
	d, ok := reg.Get("rid")
	if !ok || d.Source != SourceConfig || d.UIHidden() || d.Field != "attributes.request_id" {
		t.Errorf("config facet after delete = %+v %v", d, ok)
	}
	if !slices.Equal(names(reg.List()), names(before)) {
		t.Errorf("order changed: %v", names(reg.List()))
	}
	for _, w := range reg.Warnings() {
		if w == hiddenUIWarning("rid", KindCustom) || w == overCapWarning("rid", 5000) {
			t.Errorf("warning kept: %q", w)
		}
	}
	if _, err := cat.GetCustomFacet(ctx, "rid"); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("catalog row: %v", err)
	}
	// A List copy taken before keeps what it saw.
	for _, b := range before {
		if b.Name == "rid" && !b.UIHidden() {
			t.Error("earlier List copy lost HiddenUI")
		}
	}

	// Nothing hidden any more: a config facet can't be deleted.
	if _, err := reg.DeleteUI(ctx, "rid"); !errors.Is(err, ErrConflict) {
		t.Errorf("second delete: %v", err)
	}
	if _, err := reg.DeleteUI(ctx, "plain"); !errors.Is(err, ErrConflict) {
		t.Errorf("config delete: %v", err)
	}
}

// The hidden row disappearing from the catalog between load and delete
// is a not-found.
func TestFacets185_DeleteHiddenRowGone(t *testing.T) {
	cat := newCatalog(t)
	ctx := context.Background()
	insert185(t, cat, "rid", "attributes.rid", 0, "string")
	reg := load185(t, cat, config.CustomFacet{Name: "rid", Field: "attributes.request_id"})
	if _, err := cat.DeleteCustomFacet(ctx, "rid"); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.DeleteUI(ctx, "rid"); !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v", err)
	}
}
