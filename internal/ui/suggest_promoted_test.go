package ui

import (
	"testing"

	"github.com/dokku/logpond/internal/promote"
)

func TestFieldSuggestions_OfferPromotedFields(t *testing.T) {
	s, err := New(Options{Promoted: promote.NewSet([]promote.Field{
		{Name: "attributes.http.status_code", Type: promote.TypeNumber},
	})})
	if err != nil {
		t.Fatal(err)
	}
	items := s.fieldSuggestions("@http", 20)
	if len(items) != 1 || items[0].Text != "@http.status_code" || items[0].Kind != "custom" || items[0].Description != "Promoted attribute (number)" {
		t.Fatalf("suggestions = %+v", items)
	}
	if items := s.fieldSuggestions("lev", 20); len(items) != 1 || items[0].Text != "level" {
		t.Errorf("core suggestions changed: %+v", items)
	}
}
