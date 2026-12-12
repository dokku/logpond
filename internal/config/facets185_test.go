package config

import (
	"strings"
	"testing"
)

// #185: a custom facet's cardinality_cap in config takes 1-1000, or 0
// (unset) for the default, like a built-in cap set from the UI.
func TestValidate185_CustomFacetCapRange(t *testing.T) {
	for _, tc := range []struct {
		cap     int
		wantErr bool
	}{
		{cap: 0}, {cap: 1}, {cap: 1000},
		{cap: 1001, wantErr: true}, {cap: -1, wantErr: true},
	} {
		c := Defaults()
		c.Facets.Custom = []CustomFacet{{Name: "rid", Field: "attributes.rid", CardinalityCap: tc.cap}}
		err := c.Validate()
		if !tc.wantErr {
			if err != nil {
				t.Errorf("cap %d: %v", tc.cap, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "facets.custom[0].cardinality_cap") {
			t.Errorf("cap %d: err = %v, want a facets.custom[0].cardinality_cap error", tc.cap, err)
		}
	}
}

// #185: facets.default_cardinality_cap takes 1-1000, or 0 for 50.
func TestValidate185_DefaultCapRange(t *testing.T) {
	for _, tc := range []struct {
		cap     int
		wantErr bool
	}{
		{cap: 0}, {cap: 1}, {cap: 1000},
		{cap: 1001, wantErr: true}, {cap: -1, wantErr: true},
	} {
		c := Defaults()
		c.Facets.DefaultCardinalityCap = tc.cap
		err := c.Validate()
		if !tc.wantErr {
			if err != nil {
				t.Errorf("cap %d: %v", tc.cap, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "facets.default_cardinality_cap") {
			t.Errorf("cap %d: err = %v, want a facets.default_cardinality_cap error", tc.cap, err)
		}
	}
}
