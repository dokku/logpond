package main

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/retention"
)

// #158: the retention policy merges config with the values stored from
// the Admin page; reloads re-merge and say what changed hands.

func str158(s string) *string { return &s }

func TestRetentionLayer158(t *testing.T) {
	// A Config not built by Load carries no sources: a value that can
	// only be explicit counts as set by the file.
	c := config.Defaults()
	l, err := retentionLayer(c, "")
	if err != nil {
		t.Fatal(err)
	}
	if l.MaxAgeSource != "" || l.MaxSizeSource != "" || l.ArchiveBeforeDeleteSource != "" || l.Interval != retention.DefaultEvaluationInterval || l.Path != "" {
		t.Errorf("defaults: %+v", l)
	}
	c.Retention.MaxAge = "7d"
	c.Retention.ArchiveBeforeDelete = false
	l, _ = retentionLayer(c, "/nonexistent/logpond.yaml")
	if l.MaxAgeSource != retention.SourceFile || l.MaxSizeSource != "" || l.ArchiveBeforeDeleteSource != retention.SourceFile || l.Path != "" {
		t.Errorf("unsourced values: %+v", l)
	}
	// Load's sources win.
	c.Retention.MaxAgeSource = config.RetentionFromEnvVar
	c.Retention.ArchiveBeforeDeleteSource = config.RetentionFromEnvVar
	l, _ = retentionLayer(c, "")
	if l.MaxAgeSource != retention.SourceEnv || l.ArchiveBeforeDeleteSource != retention.SourceEnv {
		t.Errorf("sourced values: %+v", l)
	}
	c.Retention.MaxSize = "lots"
	if _, err := retentionLayer(c, ""); err == nil {
		t.Error("an invalid max_size built a layer")
	}
}

func TestReload158_ConfigAndStoredValuesChangeHands(t *testing.T) {
	ctx := context.Background()
	h := setup207(t, "")
	if h.mgr.View().ConfigPath != h.path {
		t.Errorf("config path = %q, want %q", h.mgr.View().ConfigPath, h.path)
	}
	if _, _, err := apply158(h.mgr, ctx, retention.Change{retention.FieldMaxAge: str158("1d"), retention.FieldArchiveBeforeDelete: str158("true")}, true, retention.Reviewed{}, "alice"); err != nil {
		t.Fatal(err)
	}
	if p := h.eval.Policy(); p.MaxAge.Hours() != 24 {
		t.Fatalf("policy = %+v", p)
	}

	// Config adds max_age, and archive_before_delete equal to its
	// default, which changed_fields does not list.
	h.write(t, "retention:\n  max_age: 30d\n  archive_before_delete: true\n")
	wantWarnings := []string{
		"retention.max_age is now set in config; the value set from the Admin page is ignored",
		"retention.archive_before_delete is now set in config; the value set from the Admin page is ignored",
	}
	changed, warnings, err := h.r.Reload(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(changed, "retention.max_age") || slices.Contains(changed, "retention.archive_before_delete") {
		t.Errorf("changed_fields = %v", changed)
	}
	for _, w := range wantWarnings {
		if !slices.Contains(warnings, w) {
			t.Errorf("dry run warnings %q lack %q", warnings, w)
		}
	}
	if h.eval.Policy().MaxAge.Hours() != 24 || h.mgr.View().Field(retention.FieldMaxAge).Ignored {
		t.Fatal("a dry run applied the config")
	}
	_, warnings, err = h.r.Reload(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range wantWarnings {
		if !slices.Contains(warnings, w) {
			t.Errorf("reload warnings %q lack %q", warnings, w)
		}
	}
	age := h.mgr.View().Field(retention.FieldMaxAge)
	if age.Value != "30d" || age.Source != retention.SourceFile || !age.Ignored || h.eval.Policy().MaxAge.Hours() != 30*24 {
		t.Fatalf("after the reload: %+v, policy %+v", age, h.eval.Policy())
	}
	if abd := h.mgr.View().Field(retention.FieldArchiveBeforeDelete); abd.Source != retention.SourceFile || !abd.Ignored {
		t.Errorf("archive_before_delete = %+v", abd)
	}
	// The same file again says nothing.
	if _, warnings, _ = h.r.Reload(ctx, false); len(warnings) != 0 {
		for _, w := range warnings {
			if strings.HasPrefix(w, "retention") {
				t.Errorf("unchanged reload warned %q", w)
			}
		}
	}

	// Config drops the keys: the stored values apply again.
	h.write(t, "")
	_, warnings, err = h.r.Reload(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	want := "retention.max_age is no longer set in config; the value 1d set from the Admin page applies from the next pass"
	if !slices.Contains(warnings, want) {
		t.Errorf("warnings %q lack %q", warnings, want)
	}
	if h.eval.Policy().MaxAge.Hours() != 24 {
		t.Errorf("policy = %+v", h.eval.Policy())
	}
}

func TestRetentionStartup158(t *testing.T) {
	ctx := context.Background()
	// A script backend with archive_before_delete on and no limit used
	// to refuse to start; now it starts and warns.
	h := setup207(t, "")
	var buf bytes.Buffer
	logRetentionStartup(h.mgr, slog.New(slog.NewTextHandler(&buf, nil)))
	if out := buf.String(); !strings.Contains(out, "retention policy: max_age=no limit (default), max_size=no limit (default), archive_before_delete=true (default)") ||
		strings.Contains(out, "level=WARN") {
		t.Errorf("startup log with no backend = %s", out)
	}

	if _, _, err := apply158(h.mgr, ctx, retention.Change{retention.FieldMaxSize: str158("35GB")}, true, retention.Reviewed{}, "alice"); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(h.path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Retention.MaxSize = "20GB"
	cfg.Retention.MaxSizeSource = config.RetentionFromEnvVar
	mgr, _, err := buildRetention(ctx, cfg, h.path, h.cat, h.live, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	logRetentionStartup(mgr, slog.New(slog.NewTextHandler(&buf, nil)))
	out := buf.String()
	for _, want := range []string{"max_size=20GB (env)", "level=WARN", "retention.max_size is set in config; the value 35GB set from the Admin page is ignored"} {
		if !strings.Contains(out, want) {
			t.Errorf("startup log lacks %q: %s", want, out)
		}
	}
}

// apply158 saves ch and returns the preview and the view after it.
func apply158(m *retention.Manager, ctx context.Context, ch retention.Change, confirm bool, reviewed retention.Reviewed, actor string) (retention.Preview, retention.View, error) {
	saved, err := m.Apply(ctx, ch, confirm, reviewed, actor)
	return saved.Preview, saved.After, err
}
