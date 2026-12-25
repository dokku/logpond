package extraction

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
)

func openCat(t *testing.T) *catalog.Catalog {
	t.Helper()
	c, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// cfgOf is a config whose sources come from the file.
func cfgOf(sources ...config.Source) *config.Config { return &config.Config{Sources: sources} }

// builtinCfg is a config with no sources key: the built-in default.
func builtinCfg() *config.Config {
	return &config.Config{SourcesBuiltin: true, Sources: []config.Source{{Name: "default", Extract: map[string][]string{
		"timestamp": {"timestamp", "ts", "time", "@timestamp"},
		"level":     {"level", "severity"},
		"message":   {"message", "msg"},
		"service":   {"service", "app"},
		"host":      {"host", "hostname"},
	}}}}
}

type published struct {
	cfg *config.Config
	exs map[string]*ingest.Extractor
}

type testReg struct {
	*Registry
	cat  *catalog.Catalog
	log  *bytes.Buffer
	pubs *[]published
	now  *time.Time
}

func newReg(t *testing.T, cat *catalog.Catalog, cfg *config.Config) testReg {
	t.Helper()
	buf := &bytes.Buffer{}
	r := NewRegistry(cat, slog.New(slog.NewTextHandler(buf, nil)))
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	r.SetNow(func() time.Time { mu.Lock(); defer mu.Unlock(); return now })
	pubs := &[]published{}
	r.SetPublish(func(c *config.Config, exs map[string]*ingest.Extractor) { *pubs = append(*pubs, published{c, exs}) })
	if err := r.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	return testReg{Registry: r, cat: cat, log: buf, pubs: pubs, now: &now}
}

func mustSave(t *testing.T, r testReg, source string, expect int, fields map[string][]string) Change {
	t.Helper()
	ch, err := r.Save(context.Background(), "", source, expect, fields)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	return ch
}

func extractService(t *testing.T, e *ingest.Extractor, line string) string {
	t.Helper()
	ev, err := e.Extract([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return ev.Service
}

func TestRegistry_SaveBuildsAndPublishes(t *testing.T) {
	ctx := context.Background()
	r := newReg(t, openCat(t), cfgOf(config.Source{Name: "dokku", Extract: map[string][]string{"timestamp": {"ts"}}}))
	first := r.Extractors()
	line := `{"ts":"2026-05-12T00:00:00Z","app":"web","svc":"other"}`
	if got := extractService(t, first["dokku"], line); got != "" {
		t.Fatalf("service before any rule = %q", got)
	}

	ch := mustSave(t, r, "dokku", 0, map[string][]string{"service": {"app"}})
	if ch.Revision != 1 || ch.Action != "save" || ch.NoChange {
		t.Fatalf("change = %+v", ch)
	}
	if len(ch.Before) != 0 || !reflect.DeepEqual(ch.After, map[string][]string{"service": {"app"}}) {
		t.Fatalf("before/after = %v / %v", ch.Before, ch.After)
	}
	if len(*r.pubs) != 1 {
		t.Fatalf("publishes = %d, want 1", len(*r.pubs))
	}
	pub := (*r.pubs)[0]
	if got := extractService(t, pub.exs["dokku"], line); got != "web" {
		t.Fatalf("service after the save = %q", got)
	}
	// The map handed out earlier is never changed.
	if got := extractService(t, first["dokku"], line); got != "" {
		t.Fatalf("the earlier extractor map changed: service = %q", got)
	}
	// The config's field still wins.
	ev, _ := pub.exs["dokku"].Extract([]byte(line))
	if !ev.Timestamp.Equal(time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("timestamp = %v", ev.Timestamp)
	}

	// A field left out keeps its rule; an empty list is a rule.
	ch = mustSave(t, r, "dokku", 1, map[string][]string{"host": {}})
	if ch.Revision != 2 {
		t.Fatalf("revision = %d", ch.Revision)
	}
	v, ok := r.View("dokku")
	if !ok || v.Revision != 2 || !v.Configured {
		t.Fatalf("view = %+v, %v", v, ok)
	}
	if f := v.Field("service"); f.Origin != OriginUI || !reflect.DeepEqual(f.Paths, []string{"app"}) || !f.HasUI {
		t.Fatalf("service = %+v", f)
	}
	if f := v.Field("host"); f.Origin != OriginUI || len(f.Paths) != 0 || !f.HasUI {
		t.Fatalf("host = %+v", f)
	}
	if f := v.Field("timestamp"); f.Origin != OriginConfig || f.ConfigOrigin != "file" || f.HasUI {
		t.Fatalf("timestamp = %+v", f)
	}
	if f := v.Field("level"); f.Origin != OriginNone {
		t.Fatalf("level = %+v", f)
	}

	// Saving what is already stored writes nothing and publishes nothing.
	ch = mustSave(t, r, "dokku", 2, map[string][]string{"service": {"app"}})
	if !ch.NoChange || ch.Revision != 2 || len(*r.pubs) != 2 {
		t.Fatalf("no-change save = %+v, publishes %d", ch, len(*r.pubs))
	}
	rows, _ := r.cat.ListSourceExtractVersions(ctx)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
}

func TestRegistry_SaveRefusals(t *testing.T) {
	ctx := context.Background()
	r := newReg(t, openCat(t), cfgOf(config.Source{Name: "dokku", Extract: map[string][]string{"timestamp": {"ts"}, "level": {}}}))

	if _, err := r.Save(ctx, "", "nope", 0, map[string][]string{"service": {"a"}}); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("unknown source = %v", err)
	}
	var cf *ConfigFieldError
	if _, err := r.Save(ctx, "", "dokku", 0, map[string][]string{"service": {"a"}, "timestamp": {"t"}, "level": {"l"}}); !errors.As(err, &cf) || !reflect.DeepEqual(cf.Fields, []string{"timestamp", "level"}) {
		t.Fatalf("config field = %v", err)
	}
	var inv *InvalidError
	if _, err := r.Save(ctx, "", "dokku", 0, map[string][]string{"service": {"a..b"}}); !errors.As(err, &inv) || len(inv.Errors) != 1 {
		t.Fatalf("invalid = %v", err)
	}
	if _, err := r.Save(ctx, "", "dokku", 0, map[string][]string{"service": nil}); !errors.As(err, &inv) || !strings.Contains(inv.Errors[0].Message, "reset the field") {
		t.Fatalf("null list = %v", err)
	}
	var st *StaleError
	if _, err := r.Save(ctx, "", "dokku", 3, map[string][]string{"service": {"a"}}); !errors.As(err, &st) || st.Current != 0 {
		t.Fatalf("stale = %v", err)
	}
	if rows, _ := r.cat.ListSourceExtractVersions(ctx); len(rows) != 0 {
		t.Fatalf("a refused save stored %d rows", len(rows))
	}
	if len(*r.pubs) != 0 {
		t.Fatalf("a refused save published")
	}
	mustSave(t, r, "dokku", 0, map[string][]string{"service": {"a"}})
	if _, err := r.Save(ctx, "", "dokku", 0, map[string][]string{"service": {"b"}}); !errors.As(err, &st) || st.Current != 1 {
		t.Fatalf("stale after a save = %v", err)
	}
}

func TestRegistry_ResetRestoreAndVersions(t *testing.T) {
	ctx := context.Background()
	r := newReg(t, openCat(t), cfgOf(config.Source{Name: "dokku", Extract: map[string][]string{}}))
	mustSave(t, r, "dokku", 0, map[string][]string{"service": {"app"}, "host": {"node"}})
	mustSave(t, r, "dokku", 1, map[string][]string{"service": {"svc", "app"}})

	ch, err := r.ResetField(ctx, "", "dokku", 2, "host")
	if err != nil || ch.Revision != 3 || ch.Action != "reset" {
		t.Fatalf("reset = %+v, %v", ch, err)
	}
	if !reflect.DeepEqual(ch.Before, map[string][]string{"host": {"node"}}) || len(ch.After) != 0 {
		t.Fatalf("reset change = %v / %v", ch.Before, ch.After)
	}
	if _, err := r.ResetField(ctx, "", "dokku", 3, "bogus"); err == nil {
		t.Fatal("reset of an unknown field succeeded")
	}
	// Resetting a field with no rule changes nothing.
	if ch, err = r.ResetField(ctx, "", "dokku", 3, "host"); err != nil || !ch.NoChange {
		t.Fatalf("reset again = %+v, %v", ch, err)
	}

	ch, err = r.Restore(ctx, "", "dokku", 3, 1)
	if err != nil || ch.Revision != 4 || ch.Action != "restore" || ch.RestoredFrom != 1 {
		t.Fatalf("restore = %+v, %v", ch, err)
	}
	v, _ := r.View("dokku")
	if !reflect.DeepEqual(v.Field("service").Paths, []string{"app"}) || !reflect.DeepEqual(v.Field("host").Paths, []string{"node"}) {
		t.Fatalf("after restore = %+v", v.Fields)
	}
	if _, err := r.Restore(ctx, "", "dokku", 4, 99); !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("restore of a missing version = %v", err)
	}

	ch, err = r.ResetAll(ctx, "", "dokku", 4)
	if err != nil || ch.Revision != 5 || len(ch.After) != 0 || len(ch.Before) != 2 {
		t.Fatalf("reset all = %+v, %v", ch, err)
	}
	if v, _ := r.View("dokku"); v.HasUI() {
		t.Fatalf("rules after reset all = %+v", v.Fields)
	}

	vs, ok := r.Versions("dokku")
	if !ok || len(vs) != 5 {
		t.Fatalf("versions = %d, %v", len(vs), ok)
	}
	if !vs[0].Current || vs[0].Revision != 5 || vs[1].Action != "restore" || vs[1].RestoredFrom != 1 {
		t.Fatalf("versions = %+v", vs[:2])
	}
	first := vs[4]
	if first.Revision != 1 || len(first.Changes) != 2 || first.Changes[0].Had || !first.Changes[0].Has {
		t.Fatalf("first version = %+v", first)
	}
	second := vs[3]
	if len(second.Changes) != 1 || second.Changes[0].Field != "service" ||
		!reflect.DeepEqual(second.Changes[0].Before, []string{"app"}) || !reflect.DeepEqual(second.Changes[0].After, []string{"svc", "app"}) {
		t.Fatalf("second version changes = %+v", second.Changes)
	}
	if _, ok := r.Versions("nope"); ok {
		t.Fatal("versions of an unknown source")
	}
}

// Ten versions are shown and restorable. An eleventh row is kept only
// as the base the oldest shown one is compared with.
func TestRegistry_KeepsTenVersions(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	cfg := cfgOf(config.Source{Name: "s", Extract: map[string][]string{}})
	r := newReg(t, cat, cfg)
	for i := 0; i < 14; i++ {
		mustSave(t, r, "s", i, map[string][]string{"service": {fmt.Sprintf("p%d", i)}})
	}
	check := func(r testReg) {
		t.Helper()
		vs, _ := r.Versions("s")
		if len(vs) != Keep || vs[0].Revision != 14 || vs[Keep-1].Revision != 5 {
			t.Fatalf("shown = %d versions, %d..%d", len(vs), vs[0].Revision, vs[len(vs)-1].Revision)
		}
		oldest := vs[Keep-1]
		if len(oldest.Changes) != 1 || !reflect.DeepEqual(oldest.Changes[0].Before, []string{"p3"}) {
			t.Fatalf("oldest shown version's changes = %+v", oldest.Changes)
		}
		if _, err := r.Snapshot("s", 4); !errors.Is(err, ErrVersionNotFound) {
			t.Fatalf("snapshot of the base row = %v", err)
		}
		if _, err := r.Snapshot("s", 5); err != nil {
			t.Fatalf("snapshot of the oldest shown = %v", err)
		}
	}
	check(r)
	rows, _ := cat.ListSourceExtractVersions(ctx)
	if len(rows) != Keep+1 {
		t.Fatalf("rows kept = %d, want %d", len(rows), Keep+1)
	}
	if _, err := r.Restore(ctx, "", "s", 14, 4); !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("restore of the base row = %v", err)
	}
	// The same after a restart.
	check(newReg(t, cat, cfg))
}

func TestRegistry_ReloadConflictsAndBack(t *testing.T) {
	ctx := context.Background()
	r := newReg(t, openCat(t), builtinCfg())
	v, _ := r.View("default")
	if f := v.Field("service"); f.Origin != OriginDefault || !reflect.DeepEqual(f.Paths, []string{"service", "app"}) {
		t.Fatalf("built-in service = %+v", f)
	}
	// The built-in paths can be overridden.
	mustSave(t, r, "default", 0, map[string][]string{"service": {"svc"}, "host": {"node"}})
	line := `{"svc":"a","service":"b","node":"n"}`
	if got := extractService(t, r.Extractors()["default"], line); got != "a" {
		t.Fatalf("service = %q", got)
	}

	// The config now sets service: the UI rule is kept and ignored.
	r.log.Reset()
	r.ApplyConfig(cfgOf(config.Source{Name: "default", Extract: map[string][]string{"service": {"service"}}}))
	v, _ = r.View("default")
	f := v.Field("service")
	if f.Origin != OriginConfig || !f.Ignored || !reflect.DeepEqual(f.UIPaths, []string{"svc"}) || v.Conflicts != 1 {
		t.Fatalf("conflict = %+v, conflicts %d", f, v.Conflicts)
	}
	if h := v.Field("host"); h.Origin != OriginUI || h.Ignored {
		t.Fatalf("host = %+v", h)
	}
	if l := v.Field("level"); l.Origin != OriginNone {
		t.Fatalf("level under an explicit config = %+v", l)
	}
	if got := extractService(t, r.Extractors()["default"], line); got != "b" {
		t.Fatalf("service under the config = %q", got)
	}
	if got := r.log.String(); !strings.Contains(got, "source extraction rules changed state") || !strings.Contains(got, "default.service") {
		t.Fatalf("log = %q", got)
	}
	last := (*r.pubs)[len(*r.pubs)-1]
	if got := extractService(t, last.exs["default"], line); got != "b" {
		t.Fatalf("published service = %q", got)
	}
	// A save can't touch the field, a reset deletes the ignored rule.
	var cf *ConfigFieldError
	if _, err := r.Save(ctx, "", "default", 1, map[string][]string{"service": {"x"}}); !errors.As(err, &cf) {
		t.Fatalf("save on a config field = %v", err)
	}

	// And back: the rule is in effect again.
	r.log.Reset()
	r.ApplyConfig(builtinCfg())
	if got := extractService(t, r.Extractors()["default"], line); got != "a" {
		t.Fatalf("service back on the built-in source = %q", got)
	}
	if !strings.Contains(r.log.String(), "default.service") {
		t.Fatalf("log = %q", r.log.String())
	}
	// A reload that changes no rule's state says nothing.
	r.log.Reset()
	r.ApplyConfig(builtinCfg())
	if r.log.Len() != 0 {
		t.Fatalf("log = %q", r.log.String())
	}

	r.ApplyConfig(cfgOf(config.Source{Name: "default", Extract: map[string][]string{"service": {"service"}}}))
	if ch, err := r.ResetField(ctx, "", "default", 1, "service"); err != nil || ch.Revision != 2 {
		t.Fatalf("reset of an ignored rule = %+v, %v", ch, err)
	}
	if v, _ := r.View("default"); v.Conflicts != 0 {
		t.Fatalf("conflicts after the reset = %d", v.Conflicts)
	}
}

func TestRegistry_OrphansAndDelete(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	r := newReg(t, cat, cfgOf(config.Source{Name: "a", Extract: map[string][]string{}}, config.Source{Name: "b", Extract: map[string][]string{}}))
	mustSave(t, r, "a", 0, map[string][]string{"service": {"app"}})
	if got := r.Orphans(); len(got) != 0 {
		t.Fatalf("orphans = %v", got)
	}
	if _, err := r.Delete(ctx, "a"); !errors.Is(err, ErrConfigured) {
		t.Fatalf("delete of a configured source = %v", err)
	}

	r.ApplyConfig(cfgOf(config.Source{Name: "b", Extract: map[string][]string{}}))
	if got := r.Orphans(); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("orphans = %v", got)
	}
	if _, ok := r.Extractors()["a"]; ok {
		t.Fatal("a source that left the config still has an extractor")
	}
	v, ok := r.View("a")
	if !ok || v.Configured || v.Revision != 1 || !reflect.DeepEqual(v.Field("service").UIPaths, []string{"app"}) || v.Field("service").Origin != OriginNone {
		t.Fatalf("orphan view = %+v, %v", v, ok)
	}
	if _, err := r.Save(ctx, "", "a", 1, map[string][]string{"service": {"x"}}); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("save on an orphan = %v", err)
	}
	if _, err := r.Snapshot("a", 0); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("snapshot of an orphan = %v", err)
	}

	ch, err := r.Delete(ctx, "a")
	if err != nil || ch.Action != "delete" || !reflect.DeepEqual(ch.Before, map[string][]string{"service": {"app"}}) {
		t.Fatalf("delete = %+v, %v", ch, err)
	}
	if _, ok := r.View("a"); ok {
		t.Fatal("view after delete")
	}
	if rows, _ := cat.ListSourceExtractVersions(ctx); len(rows) != 0 {
		t.Fatalf("rows after delete = %d", len(rows))
	}
	if _, err := r.Delete(ctx, "a"); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("second delete = %v", err)
	}
	if _, ok := r.View("b"); !ok {
		t.Fatal("a configured source with no rules has no view")
	}
}

// Rows that are not usable as written never stop a start.
func TestRegistry_LoadToleratesBadRows(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	add := func(source, fields string) {
		t.Helper()
		if _, err := cat.AppendSourceExtractVersion(ctx, catalog.SourceExtractVersion{Source: source, FieldsJSON: fields, Action: "save", CreatedAt: time.Now()}, 0, Keep+1); err != nil {
			t.Fatal(err)
		}
	}
	add("badjson", `{"service": [`)
	add("unknown", `{"service":["app"],"severity":["x"]}`)
	add("invalid", `{"service":["one","bad..path","three"]}`)
	add("nulls", `{"service":null}`)
	cfg := cfgOf(
		config.Source{Name: "badjson", Extract: map[string][]string{}},
		config.Source{Name: "unknown", Extract: map[string][]string{}},
		config.Source{Name: "invalid", Extract: map[string][]string{}},
		config.Source{Name: "nulls", Extract: map[string][]string{}},
	)
	r := newReg(t, cat, cfg)
	if got := r.log.String(); !strings.Contains(got, "source=badjson") || !strings.Contains(got, "source=unknown") || !strings.Contains(got, "source=invalid") {
		t.Fatalf("log = %q", got)
	}
	if strings.Contains(r.log.String(), "bad..path") {
		t.Fatalf("the log holds a stored path: %q", r.log.String())
	}
	if v, _ := r.View("badjson"); v.HasUI() || v.Revision != 1 {
		t.Fatalf("bad JSON view = %+v", v)
	}
	v, _ := r.View("unknown")
	if len(v.Fields) != len(Fields) || !reflect.DeepEqual(v.Field("service").Paths, []string{"app"}) {
		t.Fatalf("unknown field view = %+v", v)
	}
	if v, _ := r.View("nulls"); !v.Field("service").HasUI || len(v.Field("service").Paths) != 0 {
		t.Fatalf("null list view = %+v", v.Field("service"))
	}

	v, _ = r.View("invalid")
	f := v.Field("service")
	if !reflect.DeepEqual(f.UIPaths, []string{"one", "bad..path", "three"}) || !reflect.DeepEqual(f.Paths, []string{"one", "three"}) ||
		!reflect.DeepEqual(f.Stored, []int{0, 2}) || len(f.Invalid) != 1 || f.Invalid[0].Index != 1 || f.Invalid[0].Message == "" {
		t.Fatalf("invalid path view = %+v", f)
	}
	// The trace names the right stored path: "three" is candidate 1 of
	// the extractor and path 2 of the stored list.
	_, tr, err := r.Extractors()["invalid"].ExtractTrace([]byte(`{"three":"x"}`))
	if err != nil || tr.Service.Index != 1 || f.Stored[tr.Service.Index] != 2 {
		t.Fatalf("trace = %+v, %v", tr.Service, err)
	}
	// A save has to fix it: the same list doesn't validate.
	var inv *InvalidError
	if _, err := r.Save(ctx, "", "invalid", 1, map[string][]string{"service": f.UIPaths}); !errors.As(err, &inv) || inv.Errors[0].Index != 1 {
		t.Fatalf("save of the stored list = %v", err)
	}
	// Another field can still be saved, and the bad path stays stored.
	mustSave(t, r, "invalid", 1, map[string][]string{"host": {"node"}})
	if v, _ := r.View("invalid"); len(v.Field("service").Invalid) != 1 {
		t.Fatalf("invalid path after saving another field = %+v", v.Field("service"))
	}
}

func TestRegistry_SavedByName(t *testing.T) {
	ctx := context.Background()
	cat := openCat(t)
	now := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	if err := cat.CreateUser(ctx, catalog.User{ID: "u1", Username: "alice", Kind: catalog.UserKindPerson, Role: catalog.RoleAdmin, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	cfg := cfgOf(config.Source{Name: "s", Extract: map[string][]string{}})
	r := newReg(t, cat, cfg)
	if _, err := r.Save(ctx, "u1", "s", 0, map[string][]string{"service": {"a"}}); err != nil {
		t.Fatal(err)
	}
	v, _ := r.View("s")
	if v.UpdatedBy != "alice" || !v.UpdatedAt.Equal(*r.now) {
		t.Fatalf("view = %+v", v)
	}
	var st *StaleError
	if _, err := r.Save(ctx, "u1", "s", 0, map[string][]string{"service": {"b"}}); !errors.As(err, &st) || st.By != "alice" || st.Current != 1 {
		t.Fatalf("stale = %+v", st)
	}
	if v, _ := newReg(t, cat, cfg).View("s"); v.UpdatedBy != "alice" {
		t.Fatalf("after a restart: %+v", v)
	}
}

// Writers, reloads and readers together; run with -race.
func TestRegistry_ConcurrentWritesReloadsAndReads(t *testing.T) {
	ctx := context.Background()
	cfgA := cfgOf(config.Source{Name: "s", Extract: map[string][]string{}})
	cfgB := cfgOf(config.Source{Name: "s", Extract: map[string][]string{"host": {"h"}}})
	r := newReg(t, openCat(t), cfgA)
	var pubMu sync.Mutex
	r.SetPublish(func(*config.Config, map[string]*ingest.Extractor) { pubMu.Lock(); pubMu.Unlock() })
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				v, _ := r.View("s")
				_, err := r.Save(ctx, "", "s", v.Revision, map[string][]string{"service": {fmt.Sprintf("w%d-%d", w, i)}})
				var st *StaleError
				if err != nil && !errors.As(err, &st) {
					t.Errorf("save: %v", err)
				}
			}
		}()
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			if i%2 == 0 {
				r.ApplyConfig(cfgB)
			} else {
				r.ApplyConfig(cfgA)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_, _ = r.Extractors()["s"].Extract([]byte(`{"w0-1":"x"}`))
			r.Versions("s")
			r.Orphans()
		}
	}()
	wg.Wait()
	v, _ := r.View("s")
	rows, _ := r.cat.ListSourceExtractVersions(ctx)
	if len(rows) == 0 || rows[0].Revision != v.Revision {
		t.Fatalf("memory at revision %d, catalog at %+v", v.Revision, rows[0])
	}
}
