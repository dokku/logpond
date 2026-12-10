package catalog

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"
)

func openAlertCatalog(t *testing.T) *Catalog {
	t.Helper()
	c, err := Open(context.Background(), tempCatalogPath(t), nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func testRule(id string) AlertRule {
	return AlertRule{SavedQueryID: id, Enabled: true, Comparator: "above", Threshold: 50, Window: "5m",
		Delivery: "webhook", Target: "https://hooks.example.com/x"}
}

func TestAlertsMigration_Fresh(t *testing.T) {
	c := openAlertCatalog(t)
	var name string
	if err := c.DB().QueryRow(`SELECT name FROM sqlite_master WHERE type='table' AND name='saved_query_alerts'`).Scan(&name); err != nil {
		t.Fatalf("saved_query_alerts missing: %v", err)
	}
}

func TestAlertsMigration_UpgradesExistingCatalog(t *testing.T) {
	ctx := context.Background()
	path := tempCatalogPath(t)
	var before []Migration
	for _, m := range CoreMigrations() {
		if m.Version < 4 {
			before = append(before, m)
		}
	}
	c, err := Open(ctx, path, before)
	if err != nil {
		t.Fatalf("Open old: %v", err)
	}
	// A raw insert: InsertSavedQuery writes created_by, which v7 adds.
	if _, err := c.DB().ExecContext(ctx, `INSERT INTO saved_queries(id, name, query_json, created_at) VALUES ('sq-old', 'old', '{"q":"level:error"}', ?)`, time.Now().UTC()); err != nil {
		t.Fatalf("insert: %v", err)
	}
	c.Close()

	c2, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("Open upgraded: %v", err)
	}
	defer c2.Close()
	applied, _ := c2.AppliedMigrations(ctx)
	if !reflect.DeepEqual(applied, coreVersions()) {
		t.Fatalf("applied = %v, want %v", applied, coreVersions())
	}
	if err := c2.UpsertAlert(ctx, testRule("sq-old"), time.Now()); err != nil {
		t.Fatalf("upsert on upgraded catalog: %v", err)
	}
	a, err := c2.GetAlert(ctx, "sq-old")
	if err != nil || a.Name != "old" || a.State != AlertStateOK {
		t.Fatalf("GetAlert = %+v, %v", a, err)
	}
}

func TestAlerts_UpsertGetListDelete(t *testing.T) {
	ctx := context.Background()
	c := openAlertCatalog(t)
	for _, q := range []SavedQuery{{ID: "sq-b", Name: "beta", QueryJSON: `{}`}, {ID: "sq-a", Name: "Alpha", QueryJSON: `{}`}} {
		if err := c.InsertSavedQuery(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.UpsertAlert(ctx, testRule("sq-missing"), time.Now()); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("upsert missing query: err = %v, want ErrNoRows", err)
	}
	for _, id := range []string{"sq-b", "sq-a"} {
		if err := c.UpsertAlert(ctx, testRule(id), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	off := testRule("sq-b")
	off.Enabled = false
	if err := c.UpsertAlert(ctx, off, time.Now()); err != nil {
		t.Fatal(err)
	}
	all, err := c.ListAlerts(ctx, false)
	if err != nil || len(all) != 2 || all[0].Name != "Alpha" {
		t.Fatalf("ListAlerts = %+v, %v", all, err)
	}
	enabled, _ := c.ListAlerts(ctx, true)
	if len(enabled) != 1 || enabled[0].SavedQueryID != "sq-a" {
		t.Fatalf("enabled = %+v", enabled)
	}
	if ok, err := c.DeleteAlert(ctx, "sq-a"); !ok || err != nil {
		t.Fatalf("DeleteAlert = %v, %v", ok, err)
	}
	if ok, _ := c.DeleteAlert(ctx, "sq-a"); ok {
		t.Fatal("second delete reported a row")
	}
	if _, err := c.GetAlert(ctx, "sq-a"); !IsNoRows(err) {
		t.Fatalf("GetAlert after delete: %v", err)
	}
}

func TestAlerts_DeletingSavedQueryDeletesAlert(t *testing.T) {
	ctx := context.Background()
	c := openAlertCatalog(t)
	_ = c.InsertSavedQuery(ctx, SavedQuery{ID: "sq-1", Name: "one", QueryJSON: `{}`})
	if err := c.UpsertAlert(ctx, testRule("sq-1"), time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteSavedQuery(ctx, "sq-1"); err != nil {
		t.Fatal(err)
	}
	var n int
	_ = c.DB().QueryRow(`SELECT COUNT(*) FROM saved_query_alerts`).Scan(&n)
	if n != 0 {
		t.Fatalf("alerts left after saved query delete: %d", n)
	}
}

func TestAlerts_StateAcrossChecksEditsAndDisable(t *testing.T) {
	ctx := context.Background()
	c := openAlertCatalog(t)
	_ = c.InsertSavedQuery(ctx, SavedQuery{ID: "sq-1", Name: "one", QueryJSON: `{}`})
	_ = c.UpsertAlert(ctx, testRule("sq-1"), time.Now())

	at := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	if err := c.RecordAlertCheck(ctx, "sq-1", AlertCheck{CheckedAt: at, Count: 73, Exact: true,
		State: AlertStateTriggered, TriggeredAt: sql.NullTime{Time: at, Valid: true}}); err != nil {
		t.Fatal(err)
	}
	if err := c.RecordAlertNotification(ctx, "sq-1", AlertStateTriggered, at, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.RecordAlertCheck(ctx, "sq-1", AlertCheck{CheckedAt: at.Add(time.Minute), Err: "boom"}); err != nil {
		t.Fatal(err)
	}
	a, _ := c.GetAlert(ctx, "sq-1")
	if a.State != AlertStateTriggered || a.NotifiedState != AlertStateTriggered || a.LastCount.Int64 != 73 ||
		!a.LastCountExact || a.LastError != "boom" || !a.LastCheckedAt.Time.Equal(at.Add(time.Minute)) {
		t.Fatalf("after checks: %+v", a)
	}

	// Editing the rule keeps the state.
	r := testRule("sq-1")
	r.Threshold = 100
	_ = c.UpsertAlert(ctx, r, time.Now())
	a, _ = c.GetAlert(ctx, "sq-1")
	if a.State != AlertStateTriggered || a.Threshold != 100 {
		t.Fatalf("after edit: %+v", a)
	}

	if err := c.RecordAlertNotification(ctx, "sq-1", AlertStateOK, at, errors.New("down")); err != nil {
		t.Fatal(err)
	}
	a, _ = c.GetAlert(ctx, "sq-1")
	if a.NotifiedState != AlertStateTriggered || a.LastDeliveryError != "down" {
		t.Fatalf("failed delivery changed notified_state: %+v", a)
	}

	// Disabling resets to ok, and a late check cannot bring it back.
	r.Enabled = false
	_ = c.UpsertAlert(ctx, r, time.Now())
	_ = c.RecordAlertCheck(ctx, "sq-1", AlertCheck{CheckedAt: at, Count: 500, State: AlertStateTriggered})
	a, _ = c.GetAlert(ctx, "sq-1")
	if a.State != AlertStateOK || a.NotifiedState != AlertStateOK || a.TriggeredAt.Valid {
		t.Fatalf("after disable: %+v", a)
	}
}
