package catalog

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// #158: the retention_settings migration applies on a fresh catalog and
// on one created before it.
func TestRetentionSettingsMigration_FreshAndUpgraded(t *testing.T) {
	ctx := context.Background()
	fresh, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fresh.Close() })
	if !hasTable(t, fresh, "retention_settings") {
		t.Fatal("fresh catalog has no retention_settings")
	}

	path := filepath.Join(t.TempDir(), "catalog.db")
	var before []Migration
	for _, m := range CoreMigrations() {
		if m.Version < 13 {
			before = append(before, m)
		}
	}
	old, err := Open(ctx, path, before)
	if err != nil {
		t.Fatal(err)
	}
	if hasTable(t, old, "retention_settings") {
		t.Fatal("pre-v13 catalog already has retention_settings")
	}
	_ = old.Close()
	upgraded, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upgraded.Close() })
	if !hasTable(t, upgraded, "retention_settings") {
		t.Fatal("upgraded catalog has no retention_settings")
	}
}

func str158(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

func TestRetentionSettings_SetRemoveAndNoOp(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	t1 := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)
	t3 := t2.Add(time.Hour)

	// A removal with nothing stored writes no row.
	written, err := c.SetRetentionSettings(ctx, []RetentionSetting{{Field: RetentionFieldMaxAge, UpdatedAt: t1, UpdatedBy: "alice"}})
	if err != nil || len(written) != 0 {
		t.Fatalf("remove of nothing: written=%v err=%v", written, err)
	}
	if rows, _ := c.ListRetentionSettings(ctx); len(rows) != 0 {
		t.Fatalf("rows = %+v, want none", rows)
	}

	written, err = c.SetRetentionSettings(ctx, []RetentionSetting{
		{Field: RetentionFieldMaxAge, Value: str158("14d"), UpdatedAt: t1, UpdatedBy: "alice"},
		{Field: RetentionFieldArchiveBeforeDelete, Value: str158("false"), UpdatedAt: t1, UpdatedBy: "alice"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(written, []string{RetentionFieldMaxAge, RetentionFieldArchiveBeforeDelete}) {
		t.Fatalf("written = %v", written)
	}

	// The same values again change nothing, so who and when stay.
	written, err = c.SetRetentionSettings(ctx, []RetentionSetting{
		{Field: RetentionFieldMaxAge, Value: str158("14d"), UpdatedAt: t2, UpdatedBy: "bob"},
	})
	if err != nil || len(written) != 0 {
		t.Fatalf("no-op: written=%v err=%v", written, err)
	}

	// A removal keeps the row, with NULL, and records who removed it.
	written, err = c.SetRetentionSettings(ctx, []RetentionSetting{
		{Field: RetentionFieldMaxAge, UpdatedAt: t3, UpdatedBy: "carol"},
		{Field: RetentionFieldMaxSize, UpdatedAt: t3, UpdatedBy: "carol"},
	})
	if err != nil || !reflect.DeepEqual(written, []string{RetentionFieldMaxAge}) {
		t.Fatalf("remove: written=%v err=%v", written, err)
	}
	rows, err := c.ListRetentionSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []RetentionSetting{
		{Field: RetentionFieldArchiveBeforeDelete, Value: str158("false"), UpdatedAt: t1, UpdatedBy: "alice"},
		{Field: RetentionFieldMaxAge, UpdatedAt: t3, UpdatedBy: "carol"},
	}
	if len(rows) != len(want) {
		t.Fatalf("rows = %+v", rows)
	}
	for i := range want {
		if rows[i].Field != want[i].Field || rows[i].Value != want[i].Value || !rows[i].UpdatedAt.Equal(want[i].UpdatedAt) || rows[i].UpdatedBy != want[i].UpdatedBy {
			t.Errorf("row %d = %+v, want %+v", i, rows[i], want[i])
		}
	}
}

// A write that fails part way stores nothing.
func TestRetentionSettings_Atomic(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_, err = c.SetRetentionSettings(ctx, []RetentionSetting{
		{Field: RetentionFieldMaxAge, Value: str158("14d"), UpdatedBy: "alice"},
		{Field: "no_such_field", Value: str158("1"), UpdatedBy: "alice"},
	})
	if err == nil {
		t.Fatal("want an error for an unknown field")
	}
	if rows, _ := c.ListRetentionSettings(ctx); len(rows) != 0 {
		t.Fatalf("rows = %+v, want none", rows)
	}
}
