package config

import (
	"fmt"
	"strings"
	"testing"
)

func TestLoad_PromotedAttributes_YAMLAndEnv(t *testing.T) {
	path := writeConfig(t, `
promoted_attributes:
  - field: attributes.http.status_code
    type: number
  - field: attributes.http.endpoint
    type: string
`)
	c, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	got := c.Promoted()
	if len(got) != 2 || got[0].Name != "attributes.http.status_code" || got[0].Type != "number" || got[1].Type != "string" {
		t.Fatalf("Promoted() = %+v", got)
	}

	t.Setenv("LOGPOND_PROMOTED_ATTRIBUTES_JSON", `[{"field":"attributes.ok","type":"bool"}]`)
	c, err = Load(path)
	if err != nil {
		t.Fatalf("Load with env: %v", err)
	}
	if len(c.PromotedAttributes) != 1 || c.PromotedAttributes[0].Field != "attributes.ok" {
		t.Fatalf("env did not replace the list: %+v", c.PromotedAttributes)
	}
}

func TestLoad_BadPromotedAttributesJSONFails(t *testing.T) {
	t.Setenv("LOGPOND_PROMOTED_ATTRIBUTES_JSON", "not-json")
	if _, err := Load(""); err == nil {
		t.Fatal("expected parse error, got nil")
	}
}

func TestValidate_PromotedAttributes(t *testing.T) {
	c := Defaults()
	c.PromotedAttributes = []PromotedAttribute{
		{Field: "attributes.ok", Type: "number"},
		{Field: "status", Type: "number"},
		{Field: "attributes.bad..path", Type: "string"},
		{Field: "attributes.x", Type: "integer"},
		{Field: "attributes.ok", Type: "bool"},
	}
	err := c.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	for _, want := range []string{
		`promoted_attributes[1].field: "status"`,
		`promoted_attributes[2].field: "attributes.bad..path"`,
		`promoted_attributes[3].type: must be string|number|bool; got "integer"`,
		`promoted_attributes[4].field: duplicate of promoted_attributes[0]`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "promoted_attributes[0]") && !strings.Contains(err.Error(), "duplicate of promoted_attributes[0]") {
		t.Errorf("valid entry reported: %v", err)
	}

	c.PromotedAttributes = nil
	for i := 0; i <= 32; i++ {
		c.PromotedAttributes = append(c.PromotedAttributes, PromotedAttribute{Field: fmt.Sprintf("attributes.f%d", i), Type: "string"})
	}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "at most 32 fields") {
		t.Errorf("33 fields: %v, want the cap error", err)
	}
}

// #154: a case-only difference is the same field.
func TestValidate_PromotedAttributesCaseOnlyDuplicate(t *testing.T) {
	c := Defaults()
	c.PromotedAttributes = []PromotedAttribute{
		{Field: "attributes.region", Type: "string"},
		{Field: "attributes.Region", Type: "number"},
	}
	err := c.Validate()
	if err == nil || !strings.Contains(err.Error(), "promoted_attributes[1].field: duplicate of promoted_attributes[0]") {
		t.Fatalf("Validate = %v, want a case-only duplicate error", err)
	}
}

func TestReloadable_PromotedAttributesReload(t *testing.T) {
	a := Defaults()
	b := Defaults()
	b.PromotedAttributes = []PromotedAttribute{{Field: "attributes.status", Type: "number"}}
	if viol := a.Reloadable(b); len(viol) != 0 {
		t.Fatalf("promoted_attributes not reloadable: %v", viol)
	}
}

// #224: promoted fields take quoted segments; the same path written two
// ways is a duplicate, and Promoted returns the canonical names.
func TestPromoted224_QuotedPaths(t *testing.T) {
	t.Setenv("LOGPOND_PROMOTED_ATTRIBUTES_JSON", `[{"field":"attributes.label.\"com.dokku.process-type\"","type":"string"},{"field":"attributes.\"http\".status","type":"number"}]`)
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	got := c.Promoted()
	if len(got) != 2 || got[0].Name != `attributes.label."com.dokku.process-type"` || got[1].Name != "attributes.http.status" {
		t.Errorf("Promoted = %+v", got)
	}
	c.PromotedAttributes = append(c.PromotedAttributes, PromotedAttribute{Field: "attributes.HTTP.status", Type: "number"}, PromotedAttribute{Field: "attributes.a.*", Type: "string"})
	err = c.Validate()
	if err == nil || !strings.Contains(err.Error(), "promoted_attributes[2].field: duplicate of promoted_attributes[1]") || !strings.Contains(err.Error(), `promoted_attributes[3].field: "attributes.a.*"`) {
		t.Errorf("Validate = %v", err)
	}
}
