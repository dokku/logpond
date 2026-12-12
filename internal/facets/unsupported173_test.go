package facets

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/dokku/logpond/internal/config"
)

// #173: message and raw can't be facets. Creating one is refused on the
// field; one already stored, in the catalog or config, loads with a
// warning that deleting it drops.
func TestFacets173_MessageAndRawRefused(t *testing.T) {
	cat := newCatalog(t)
	ctx := context.Background()
	reg := load185(t, cat)
	for _, field := range []string{"message", "raw"} {
		_, err := reg.CreateUI(ctx, CreateInput{Name: "f-" + field, Field: field})
		var fe *FieldError
		if !errors.As(err, &fe) || fe.Field != "field" || !errors.Is(err, ErrInvalid) || fe.Message != unsupportedMessage {
			t.Errorf("create on %s: %v", field, err)
		}
	}
	if _, err := reg.CreateUI(ctx, CreateInput{Name: "ok", Field: "attributes.message"}); err != nil {
		t.Errorf("an attribute named message: %v", err)
	}
}

func TestFacets173_StoredMessageFacetWarns(t *testing.T) {
	cat := newCatalog(t)
	ctx := context.Background()
	insert185(t, cat, "msg", "message", 0, "string")
	reg := load185(t, cat, config.CustomFacet{Name: "rawc", Field: "raw"})
	w := reg.Warnings()
	if !slices.Contains(w, unsupportedWarning("msg", "message")) || !slices.Contains(w, unsupportedWarning("rawc", "raw")) {
		t.Fatalf("warnings = %v", w)
	}
	if _, ok := reg.Get("msg"); !ok {
		t.Fatal("stored facet dropped")
	}
	if _, err := reg.DeleteUI(ctx, "msg"); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(reg.Warnings(), unsupportedWarning("msg", "message")) {
		t.Error("warning kept after the delete")
	}
}
