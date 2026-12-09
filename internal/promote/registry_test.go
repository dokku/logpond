package promote

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

func uiRow(field, typ string, minute int) catalog.PromotedAttribute {
	at := time.Date(2026, 12, 1, 10, minute, 0, 0, time.UTC)
	return catalog.PromotedAttribute{Field: field, Type: typ, CreatedAt: at, UpdatedAt: at}
}

func configFields(n int) []Field {
	out := make([]Field, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, Field{Name: fmt.Sprintf("attributes.c%d", i), Type: TypeString})
	}
	return out
}

func TestMerge_Sources(t *testing.T) {
	config := []Field{{Name: "attributes.status", Type: TypeNumber}, {Name: "attributes.ok", Type: TypeBool}}
	ui := []catalog.PromotedAttribute{
		uiRow("attributes.region", "string", 1),
		uiRow("attributes.STATUS", "string", 2), // case-only, different type
		uiRow("attributes.ok", "bool", 3),       // same type
	}
	entries, effective := Merge(config, ui)
	if len(entries) != 5 {
		t.Fatalf("entries = %+v", entries)
	}
	want := []struct {
		name   string
		source Source
		status Status
		ctype  Type
	}{
		{"attributes.status", SourceConfig, StatusApplied, ""},
		{"attributes.ok", SourceConfig, StatusApplied, ""},
		{"attributes.region", SourceUI, StatusApplied, ""},
		{"attributes.STATUS", SourceUI, StatusConfigWins, TypeNumber},
		{"attributes.ok", SourceUI, StatusConfigWins, TypeBool},
	}
	for i, w := range want {
		e := entries[i]
		if e.Field.Name != w.name || e.Source != w.source || e.Status != w.status || e.ConfigType != w.ctype {
			t.Errorf("entries[%d] = %+v, want %+v", i, e, w)
		}
	}
	if len(effective) != 3 || effective[2].Name != "attributes.region" {
		t.Errorf("effective = %+v", effective)
	}
	if entries[2].CreatedAt.IsZero() || !entries[0].CreatedAt.IsZero() {
		t.Errorf("timestamps: ui %v config %v", entries[2].CreatedAt, entries[0].CreatedAt)
	}
}

func TestMerge_OverLimitParksNewest(t *testing.T) {
	config := configFields(30)
	ui := []catalog.PromotedAttribute{
		uiRow("attributes.c0", "number", 0), // config_wins, doesn't count
		uiRow("attributes.a", "string", 1),
		uiRow("attributes.b", "string", 2),
		uiRow("attributes.c", "string", 3),
		uiRow("attributes.d", "string", 4),
	}
	entries, effective := Merge(config, ui)
	if len(effective) != MaxFields {
		t.Fatalf("effective = %d, want %d", len(effective), MaxFields)
	}
	got := map[string]Status{}
	for _, e := range entries[30:] {
		got[e.Field.Name] = e.Status
	}
	want := map[string]Status{
		"attributes.c0": StatusConfigWins,
		"attributes.a":  StatusApplied,
		"attributes.b":  StatusApplied,
		"attributes.c":  StatusOverLimit,
		"attributes.d":  StatusOverLimit,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %s, want %s", k, got[k], v)
		}
	}
}

func promote154Registry(t *testing.T, config []Field) (*Registry, *catalog.Catalog, *Set) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	set := NewSet(nil)
	r := NewRegistry(cat, set, nil)
	if err := r.Load(context.Background(), config); err != nil {
		t.Fatal(err)
	}
	return r, cat, set
}

func TestRegistry_CreateUpdateDelete(t *testing.T) {
	ctx := context.Background()
	r, cat, set := promote154Registry(t, []Field{{Name: "attributes.status", Type: TypeNumber}})

	e, err := r.Create(ctx, Field{Name: "attributes.region", Type: TypeString})
	if err != nil {
		t.Fatal(err)
	}
	if e.Source != SourceUI || e.Status != StatusApplied || e.CreatedAt.IsZero() {
		t.Errorf("created = %+v", e)
	}
	if f, ok := set.Snapshot().Lookup("attributes.region"); !ok || f.Type != TypeString {
		t.Errorf("Set after create: %+v %v", f, ok)
	}
	if r.Used() != 2 || !r.Known("ATTRIBUTES.REGION") || !r.Known("attributes.status") || r.Known("attributes.none") {
		t.Errorf("Used %d, Known wrong", r.Used())
	}

	// Conflicts, exact and ignoring case, against both sources.
	for _, name := range []string{"attributes.status", "attributes.Status", "attributes.region", "attributes.REGION"} {
		_, err := r.Create(ctx, Field{Name: name, Type: TypeBool})
		var ce *ConflictError
		if !errors.Is(err, ErrConflict) || !errors.As(err, &ce) {
			t.Errorf("create %s: err = %v, want conflict", name, err)
		}
	}
	// Invalid name and type.
	for _, f := range []Field{{Name: "status", Type: TypeString}, {Name: "attributes.a b", Type: TypeString}, {Name: "attributes.x", Type: "float"}} {
		_, err := r.Create(ctx, f)
		var ie *InvalidError
		if !errors.Is(err, ErrInvalid) || !errors.As(err, &ie) {
			t.Errorf("create %+v: err = %v, want invalid", f, err)
		}
	}

	before, after, err := r.Update(ctx, "attributes.REGION", TypeNumber)
	if err != nil {
		t.Fatal(err)
	}
	if before.Field.Type != TypeString || after.Field.Type != TypeNumber || after.Field.Name != "attributes.region" {
		t.Errorf("update before %+v after %+v", before, after)
	}
	if f, _ := set.Snapshot().Lookup("attributes.region"); f.Type != TypeNumber {
		t.Errorf("Set after update: %+v", f)
	}
	stored, _, _ := cat.GetPromotedAttribute(ctx, "attributes.region")
	if stored.Type != "number" {
		t.Errorf("catalog after update: %+v", stored)
	}

	// Config-only and unknown.
	if _, _, err := r.Update(ctx, "attributes.status", TypeString); !errors.Is(err, ErrConflict) {
		t.Errorf("update config-only: %v", err)
	}
	if _, err := r.Delete(ctx, "attributes.status"); !errors.Is(err, ErrConflict) {
		t.Errorf("delete config-only: %v", err)
	}
	if _, _, err := r.Update(ctx, "attributes.none", TypeString); !errors.Is(err, ErrNotFound) {
		t.Errorf("update unknown: %v", err)
	}
	if _, err := r.Delete(ctx, "attributes.none"); !errors.Is(err, ErrNotFound) {
		t.Errorf("delete unknown: %v", err)
	}

	before, err = r.Delete(ctx, "attributes.Region")
	if err != nil || before.Field.Name != "attributes.region" || before.Field.Type != TypeNumber {
		t.Fatalf("delete = %+v, %v", before, err)
	}
	if _, ok := set.Snapshot().Lookup("attributes.region"); ok || r.Known("attributes.region") {
		t.Error("deleted field still promoted")
	}
}

func TestRegistry_Limit(t *testing.T) {
	ctx := context.Background()
	r, _, _ := promote154Registry(t, configFields(31))
	if _, err := r.Create(ctx, Field{Name: "attributes.u1", Type: TypeString}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Create(ctx, Field{Name: "attributes.u2", Type: TypeString}); !errors.Is(err, ErrLimit) {
		t.Fatalf("33rd: err = %v, want ErrLimit", err)
	}
}

func TestRegistry_ApplyConfigWinsAndOverLimit(t *testing.T) {
	ctx := context.Background()
	r, _, set := promote154Registry(t, nil)
	if _, err := r.Create(ctx, Field{Name: "attributes.region", Type: TypeString}); err != nil {
		t.Fatal(err)
	}
	r.now = func() time.Time { return time.Now().Add(time.Second) }
	if _, err := r.Create(ctx, Field{Name: "attributes.newer", Type: TypeString}); err != nil {
		t.Fatal(err)
	}

	// Config adds the UI field with another type: config wins.
	r.Apply([]Field{{Name: "attributes.Region", Type: TypeNumber}})
	if f, _ := set.Snapshot().Lookup("attributes.Region"); f.Type != TypeNumber {
		t.Errorf("Set = %+v, want the config type", f)
	}
	if _, ok := set.Snapshot().Lookup("attributes.region"); ok {
		t.Error("UI spelling still in the Set")
	}
	var region Entry
	for _, e := range r.Entries() {
		if e.Source == SourceUI && e.Field.Name == "attributes.region" {
			region = e
		}
	}
	if region.Status != StatusConfigWins || region.ConfigType != TypeNumber {
		t.Errorf("region entry = %+v", region)
	}
	if !r.Known("attributes.region") {
		t.Error("config_wins row not Known")
	}
	// A config_wins row can be updated.
	if _, _, err := r.Update(ctx, "attributes.region", TypeBool); err != nil {
		t.Errorf("update config_wins row: %v", err)
	}

	// Removing it from config applies the UI row again.
	r.Apply(nil)
	if f, ok := set.Snapshot().Lookup("attributes.region"); !ok || f.Type != TypeBool {
		t.Errorf("Set after config removal = %+v %v", f, ok)
	}

	// Config pushes past the limit: the newest UI row parks.
	r.Apply(configFields(31))
	statuses := map[string]Status{}
	for _, e := range r.Entries() {
		statuses[e.Field.Name] = e.Status
	}
	if statuses["attributes.region"] != StatusApplied || statuses["attributes.newer"] != StatusOverLimit {
		t.Errorf("statuses = region %s newer %s", statuses["attributes.region"], statuses["attributes.newer"])
	}
	if r.Used() != MaxFields || !r.Known("attributes.newer") {
		t.Errorf("Used %d", r.Used())
	}
	// An over_limit row can be deleted; deleting an applied one lets the
	// parked row apply.
	if _, err := r.Delete(ctx, "attributes.region"); err != nil {
		t.Fatal(err)
	}
	if _, ok := set.Snapshot().Lookup("attributes.newer"); !ok {
		t.Error("parked row not applied after a delete freed a slot")
	}
}

func TestRegistry_LoadReadsCatalog(t *testing.T) {
	ctx := context.Background()
	r, cat, _ := promote154Registry(t, nil)
	if _, err := r.Create(ctx, Field{Name: "attributes.region", Type: TypeString}); err != nil {
		t.Fatal(err)
	}
	set := NewSet(nil)
	r2 := NewRegistry(cat, set, nil)
	if err := r2.Load(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := set.Snapshot().Lookup("attributes.region"); !ok {
		t.Error("Load didn't apply the stored row")
	}
}

func TestRegistry_NilSafe(t *testing.T) {
	var r *Registry
	if r.Entries() != nil || r.Used() != 0 || r.Known("attributes.a") {
		t.Error("nil registry not empty")
	}
}

// Two creates racing for the 32nd slot: exactly one wins.
func TestRegistry_RaceForLastSlot(t *testing.T) {
	ctx := context.Background()
	r, _, _ := promote154Registry(t, configFields(31))
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = r.Create(ctx, Field{Name: fmt.Sprintf("attributes.race%d", i), Type: TypeString})
		}(i)
	}
	wg.Wait()
	ok, limit := 0, 0
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, ErrLimit):
			limit++
		default:
			t.Errorf("unexpected error %v", err)
		}
	}
	if ok != 1 || limit != 1 || r.Used() != MaxFields {
		t.Errorf("ok %d limit %d used %d", ok, limit, r.Used())
	}
}

// A reload running alongside writes never drops a write.
func TestRegistry_ApplyDoesNotLoseWrites(t *testing.T) {
	ctx := context.Background()
	r, cat, set := promote154Registry(t, nil)
	configs := [][]Field{nil, {{Name: "attributes.cfg", Type: TypeNumber}}}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			r.Apply(configs[i%2])
		}
	}()
	for i := 0; i < 40; i++ {
		name := fmt.Sprintf("attributes.w%d", i)
		if _, err := r.Create(ctx, Field{Name: name, Type: TypeString}); err != nil && !errors.Is(err, ErrLimit) {
			t.Fatal(err)
		}
		if i%3 == 0 {
			if _, err := r.Delete(ctx, name); err != nil {
				t.Fatal(err)
			}
		}
	}
	close(stop)
	wg.Wait()
	r.Apply(configs[1])

	rows, err := cat.ListPromotedAttributes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, want := Merge(configs[1], rows)
	got := set.Snapshot()
	if got.Len() != len(want) {
		t.Fatalf("Set has %d fields, a fresh merge has %d", got.Len(), len(want))
	}
	for _, f := range want {
		if g, ok := got.Lookup(f.Name); !ok || g.Type != f.Type {
			t.Errorf("Set missing %+v", f)
		}
	}
}
