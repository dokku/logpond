package facets

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
)

func loadReg(t *testing.T, cat *catalog.Catalog, cfg *config.Config) *Registry {
	t.Helper()
	reg := New(Options{Catalog: cat})
	if err := reg.Load(context.Background(), cfg); err != nil {
		t.Fatalf("load: %v", err)
	}
	return reg
}

func mustGet(t *testing.T, reg *Registry, name string) Definition {
	t.Helper()
	d, ok := reg.Get(name)
	if !ok {
		t.Fatalf("%s missing", name)
	}
	return d
}

func hasWarning(reg *Registry, sub string) bool {
	for _, w := range reg.Warnings() {
		if strings.Contains(w, sub) {
			return true
		}
	}
	return false
}

// #155: config wins, then the UI cap, then the default.
func TestBuiltinCap_Precedence(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	if err := cat.SetBuiltinFacetCap(ctx, "host", 7, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := cat.SetBuiltinFacetCap(ctx, "level", 25, time.Time{}); err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Facets.Builtin.Level.Cap = 10
	cfg.Facets.Builtin.Source.Cap = 30
	reg := loadReg(t, cat, cfg)

	for _, tc := range []struct {
		name          string
		cap, ui, conf int
		source        CapSource
		conflict      bool
	}{
		{"service", 100, 0, 0, CapSourceDefault, false},
		{"host", 7, 7, 0, CapSourceUI, false},
		{"source", 30, 0, 30, CapSourceConfig, false},
		{"level", 10, 25, 10, CapSourceConfig, true},
	} {
		d := mustGet(t, reg, tc.name)
		if d.CardinalityCap != tc.cap || d.UICap != tc.ui || d.ConfigCap != tc.conf || d.CapSource != tc.source || d.Conflict() != tc.conflict {
			t.Errorf("%s: %+v", tc.name, d)
		}
	}
	if !hasWarning(reg, `built-in facet "level": config cap 10 wins over UI cap 25`) {
		t.Errorf("warnings = %v", reg.Warnings())
	}
}

func TestBuiltinCap_ConfigOverLimitUsedAsMax(t *testing.T) {
	cfg := config.Defaults()
	cfg.Facets.Builtin.Service.Cap = 5000
	reg := loadReg(t, newCatalog(t), cfg)
	d := mustGet(t, reg, "service")
	if d.CardinalityCap != MaxBuiltinCap || d.ConfigCap != MaxBuiltinCap || d.CapSource != CapSourceConfig {
		t.Errorf("service: %+v", d)
	}
	if !hasWarning(reg, "facets.builtin.service.cap 5000 is over 1000; using 1000") {
		t.Errorf("warnings = %v", reg.Warnings())
	}
}

func TestBuiltinCap_UnknownRowSkipped(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	if err := cat.SetBuiltinFacetCap(ctx, "bogus", 3, time.Time{}); err != nil {
		t.Fatal(err)
	}
	reg := loadReg(t, cat, config.Defaults())
	if _, ok := reg.Get("bogus"); ok {
		t.Error("bogus row became a facet")
	}
	if !hasWarning(reg, `builtin_facet_caps row "bogus" is not a built-in facet; ignored`) {
		t.Errorf("warnings = %v", reg.Warnings())
	}
}

func TestUpdateBuiltinCap_SetClearAndNoOps(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	reg := loadReg(t, cat, config.Defaults())

	before, after, err := reg.UpdateBuiltinCap(ctx, "host", 7)
	if err != nil {
		t.Fatal(err)
	}
	if before.CardinalityCap != 50 || before.CapSource != CapSourceDefault || after.CardinalityCap != 7 || after.UICap != 7 || after.CapSource != CapSourceUI {
		t.Errorf("set: before %+v after %+v", before, after)
	}
	if got := mustGet(t, reg, "host"); got.CardinalityCap != 7 {
		t.Errorf("registry host cap = %d", got.CardinalityCap)
	}
	rows, _ := cat.ListBuiltinFacetCaps(ctx)
	if len(rows) != 1 || rows[0].Cap != 7 {
		t.Fatalf("rows = %+v", rows)
	}
	stamp := rows[0].UpdatedAt

	// The same value writes nothing.
	time.Sleep(5 * time.Millisecond)
	before, after, err = reg.UpdateBuiltinCap(ctx, "host", 7)
	if err != nil || before != after {
		t.Fatalf("same value: %v %+v %+v", err, before, after)
	}
	rows, _ = cat.ListBuiltinFacetCaps(ctx)
	if !rows[0].UpdatedAt.Equal(stamp) {
		t.Error("same value rewrote the row")
	}

	// 0 clears.
	_, after, err = reg.UpdateBuiltinCap(ctx, "host", 0)
	if err != nil || after.CardinalityCap != 50 || after.UICap != 0 || after.CapSource != CapSourceDefault {
		t.Fatalf("clear: %v %+v", err, after)
	}
	rows, _ = cat.ListBuiltinFacetCaps(ctx)
	if len(rows) != 0 {
		t.Fatalf("rows after clear = %+v", rows)
	}

	// Clearing with nothing stored is a no-op.
	before, after, err = reg.UpdateBuiltinCap(ctx, "host", 0)
	if err != nil || before != after {
		t.Fatalf("empty clear: %v", err)
	}
}

func TestUpdateBuiltinCap_Validation(t *testing.T) {
	ctx := context.Background()
	reg := loadReg(t, newCatalog(t), config.Defaults())
	if _, _, err := reg.UpdateBuiltinCap(ctx, "host", MaxBuiltinCap); err != nil {
		t.Errorf("1000: %v", err)
	}
	for _, c := range []int{-1, MaxBuiltinCap + 1} {
		_, _, err := reg.UpdateBuiltinCap(ctx, "host", c)
		var fe *FieldError
		if !errors.Is(err, ErrInvalid) || !errors.As(err, &fe) || fe.Field != "cardinality_cap" {
			t.Errorf("cap %d: err = %v", c, err)
		}
	}
	if _, _, err := reg.UpdateBuiltinCap(ctx, "nope", 5); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown: %v", err)
	}
	if _, err := reg.CreateUI(ctx, CreateInput{Name: "rid", Field: "attributes.rid"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := reg.UpdateBuiltinCap(ctx, "rid", 5); !errors.Is(err, ErrConflict) {
		t.Errorf("custom: %v", err)
	}
}

func TestPatchBuiltin_Label(t *testing.T) {
	ctx := context.Background()
	reg := loadReg(t, newCatalog(t), config.Defaults())
	same := "Level"
	cap := 8
	_, after, err := reg.PatchBuiltin(ctx, "level", PatchInput{DisplayLabel: &same, CardinalityCap: &cap})
	if err != nil || after.CardinalityCap != 8 {
		t.Fatalf("equal label: %v %+v", err, after)
	}
	other := "Severity"
	_, _, err = reg.PatchBuiltin(ctx, "level", PatchInput{DisplayLabel: &other})
	var fe *FieldError
	if !errors.Is(err, ErrConflict) || !errors.As(err, &fe) || fe.Field != "display_label" {
		t.Fatalf("other label: %v", err)
	}
	before, after, err := reg.PatchBuiltin(ctx, "level", PatchInput{})
	if err != nil || before != after {
		t.Fatalf("empty patch: %v", err)
	}
}

// A UI cap saved while config wins applies once a reload drops the
// config value, and config wins again when a reload brings it back.
func TestBuiltinCap_ReloadFlipsConfigWins(t *testing.T) {
	ctx := context.Background()
	cfg := config.Defaults()
	cfg.Facets.Builtin.Level.Cap = 10
	reg := loadReg(t, newCatalog(t), cfg)
	_, after, err := reg.UpdateBuiltinCap(ctx, "level", 25)
	if err != nil || after.CardinalityCap != 10 || after.UICap != 25 || !after.Conflict() {
		t.Fatalf("save under config: %v %+v", err, after)
	}
	if err := reg.Load(ctx, config.Defaults()); err != nil {
		t.Fatal(err)
	}
	if d := mustGet(t, reg, "level"); d.CardinalityCap != 25 || d.CapSource != CapSourceUI {
		t.Errorf("after config removed: %+v", d)
	}
	if err := reg.Load(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if d := mustGet(t, reg, "level"); d.CardinalityCap != 10 || !d.Conflict() {
		t.Errorf("after config back: %+v", d)
	}
}

// #155 fixed: a custom facet's cap set to 0 falls back to the configured
// default at once, and CreateUI uses that default too.
func TestCustomCap_ZeroAndCreateUseConfiguredDefault(t *testing.T) {
	ctx := context.Background()
	cfg := config.Defaults()
	cfg.Facets.DefaultCardinalityCap = 33
	reg := loadReg(t, newCatalog(t), cfg)
	d, err := reg.CreateUI(ctx, CreateInput{Name: "rid", Field: "attributes.rid"})
	if err != nil || d.CardinalityCap != 33 {
		t.Fatalf("create: %v %+v", err, d)
	}
	cap := 12
	if _, err := reg.UpdateUI(ctx, "rid", PatchInput{CardinalityCap: &cap}); err != nil {
		t.Fatal(err)
	}
	zero := 0
	d, err = reg.UpdateUI(ctx, "rid", PatchInput{CardinalityCap: &zero})
	if err != nil || d.CardinalityCap != 33 {
		t.Fatalf("reset: %v %+v", err, d)
	}
}

// Load and writes don't interleave: after concurrent reloads and cap
// writes, memory matches the catalog.
// A write that lands while Load sits between its catalog read and its
// swap must not be lost: writeMu makes the write wait for Load.
func TestBuiltinCap_WriteDuringLoadIsKept(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	reg := loadReg(t, cat, config.Defaults())
	reached := make(chan struct{})
	release := make(chan struct{})
	reg.afterLoadRead = func() {
		close(reached)
		<-release
	}
	loadErr := make(chan error, 1)
	go func() { loadErr <- reg.Load(ctx, config.Defaults()) }()
	<-reached

	writeErr := make(chan error, 1)
	go func() {
		_, _, err := reg.UpdateBuiltinCap(ctx, "host", 77)
		writeErr <- err
	}()
	select {
	case err := <-writeErr:
		// Only possible without writeMu; the check below then fails.
		writeErr <- err
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-loadErr; err != nil {
		t.Fatal(err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	reg.afterLoadRead = nil

	rows, err := cat.ListBuiltinFacetCaps(ctx)
	if err != nil || len(rows) != 1 || rows[0].Cap != 77 {
		t.Fatalf("rows %+v %v", rows, err)
	}
	if d := mustGet(t, reg, "host"); d.CardinalityCap != 77 || d.CapSource != CapSourceUI {
		t.Errorf("memory cap %d (%s), catalog 77", d.CardinalityCap, d.CapSource)
	}
}

func TestAuditChanges(t *testing.T) {
	ctx := context.Background()
	cfg := config.Defaults()
	cfg.Facets.Builtin.Level.Cap = 10
	reg := loadReg(t, newCatalog(t), cfg)
	before, after, err := reg.UpdateBuiltinCap(ctx, "level", 25)
	if err != nil {
		t.Fatal(err)
	}
	b, a, changed := AuditChanges(before, after)
	if !changed || b["ui_cardinality_cap"] != nil || a["ui_cardinality_cap"] != 25 || a["cap_source"] != "config" || b["cardinality_cap"] != a["cardinality_cap"] {
		t.Errorf("changed=%v before=%v after=%v", changed, b, a)
	}
	if _, _, changed := AuditChanges(after, after); changed {
		t.Error("equal definitions reported as changed")
	}
	if _, ok := AuditChange(Definition{Kind: KindCustom})["cap_source"]; ok {
		t.Error("custom facet has cap_source")
	}
}
