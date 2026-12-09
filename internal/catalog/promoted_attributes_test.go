package catalog

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// #154: the promoted_attributes migration applies on a fresh catalog
// and on one created before it, keeping older rows.
func TestPromotedAttributesMigration_FreshAndUpgraded(t *testing.T) {
	ctx := context.Background()
	fresh, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fresh.Close() })

	path := filepath.Join(t.TempDir(), "catalog.db")
	var before []Migration
	for _, m := range CoreMigrations() {
		if m.Version < 6 {
			before = append(before, m)
		}
	}
	old, err := Open(ctx, path, before)
	if err != nil {
		t.Fatal(err)
	}
	if hasTable(t, old, "promoted_attributes") {
		t.Fatal("pre-v6 catalog already has promoted_attributes")
	}
	// A raw insert: InsertSavedQuery writes created_by, which v7 adds.
	if _, err := old.DB().Exec(`INSERT INTO saved_queries (id, name, query_json, created_at) VALUES ('sq-1', 'kept', '{}', CURRENT_TIMESTAMP)`); err != nil {
		t.Fatal(err)
	}
	_ = old.Close()
	upgraded, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upgraded.Close() })

	for name, cat := range map[string]*Catalog{"fresh": fresh, "upgraded": upgraded} {
		applied, err := cat.AppliedMigrations(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(applied, coreVersions()) {
			t.Errorf("%s: applied %v, want %v", name, applied, coreVersions())
		}
		if !hasTable(t, cat, "promoted_attributes") {
			t.Errorf("%s: promoted_attributes missing", name)
		}
	}
	if _, err := upgraded.GetSavedQuery(ctx, "sq-1"); err != nil {
		t.Errorf("saved query lost on upgrade: %v", err)
	}
}

func TestPromotedAttributes_CRUD(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := c.InsertPromotedAttribute(ctx, PromotedAttribute{Field: "attributes.region", Type: "string", CreatedAt: t0}); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertPromotedAttribute(ctx, PromotedAttribute{Field: "attributes.a", Type: "number", CreatedAt: t0.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}

	// Duplicate, exact and case-only.
	for _, f := range []string{"attributes.region", "attributes.Region"} {
		err := c.InsertPromotedAttribute(ctx, PromotedAttribute{Field: f, Type: "bool"})
		if !errors.Is(err, ErrPromotedAttributeExists) {
			t.Errorf("insert %s: err = %v, want ErrPromotedAttributeExists", f, err)
		}
	}

	// The type CHECK.
	if err := c.InsertPromotedAttribute(ctx, PromotedAttribute{Field: "attributes.bad", Type: "float"}); err == nil || errors.Is(err, ErrPromotedAttributeExists) {
		t.Errorf("insert with bad type: err = %v, want a CHECK error", err)
	}

	list, err := c.ListPromotedAttributes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Field != "attributes.region" || list[1].Field != "attributes.a" {
		t.Fatalf("list = %+v, want region then a (created_at order)", list)
	}
	if !list[0].CreatedAt.Equal(t0) || !list[0].UpdatedAt.Equal(t0) {
		t.Errorf("timestamps = %v / %v, want %v", list[0].CreatedAt, list[0].UpdatedAt, t0)
	}

	// Get ignores case and returns the stored spelling.
	got, ok, err := c.GetPromotedAttribute(ctx, "ATTRIBUTES.REGION")
	if err != nil || !ok || got.Field != "attributes.region" {
		t.Fatalf("get = %+v, %v, %v", got, ok, err)
	}
	if _, ok, err := c.GetPromotedAttribute(ctx, "attributes.none"); err != nil || ok {
		t.Fatalf("get missing = %v, %v", ok, err)
	}

	t1 := t0.Add(time.Hour)
	if err := c.UpdatePromotedAttributeType(ctx, "attributes.REGION", "bool", t1); err != nil {
		t.Fatal(err)
	}
	got, _, _ = c.GetPromotedAttribute(ctx, "attributes.region")
	if got.Type != "bool" || !got.UpdatedAt.Equal(t1) || !got.CreatedAt.Equal(t0) {
		t.Errorf("after update = %+v", got)
	}
	if err := c.UpdatePromotedAttributeType(ctx, "attributes.none", "bool", t1); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("update missing: err = %v, want sql.ErrNoRows", err)
	}

	ok, err = c.DeletePromotedAttribute(ctx, "Attributes.Region")
	if err != nil || !ok {
		t.Fatalf("delete = %v, %v", ok, err)
	}
	ok, err = c.DeletePromotedAttribute(ctx, "attributes.region")
	if err != nil || ok {
		t.Fatalf("second delete = %v, %v", ok, err)
	}
}
