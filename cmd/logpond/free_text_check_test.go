package main

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// The first start after #321 logs each saved query whose free text now
// matches differently, once: a second start logs nothing.
func TestCheckFreeText_LogsOnce(t *testing.T) {
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	for _, sq := range []catalog.SavedQuery{
		{ID: "sq-words", Name: "two words", QueryJSON: `{"q":"connection refused"}`},
		{ID: "sq-phrase", Name: "a phrase", QueryJSON: `{"q":"\"connection refused\" service:api"}`},
		{ID: "sq-nested", Name: "nested", QueryJSON: `{"q":"-timeout","search":"x"}`},
		{ID: "sq-filter", Name: "filter only", QueryJSON: `{"filter":{"field":"level","op":"eq","value":"error"}}`},
		{ID: "sq-broken", Name: "not json", QueryJSON: `{`},
	} {
		sq.CreatedAt = now
		if err := cat.InsertSavedQuery(ctx, sq); err != nil {
			t.Fatal(err)
		}
	}
	if err := cat.UpsertAlert(ctx, catalog.AlertRule{SavedQueryID: "sq-words", Enabled: true, Comparator: "above", Threshold: 1, Window: "5m", Delivery: "webhook", Target: "http://example.invalid"}, now); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	if err := checkFreeText(ctx, cat, logger, now); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("logged %d lines, want 2 queries and a total:\n%s", len(lines), out)
	}
	for _, want := range []string{
		`saved_query_id=sq-words name="two words" alert_enabled=true reasons=[terms]`,
		`saved_query_id=sq-nested name=nested alert_enabled=false reasons="[nested term]"`,
		"2 saved queries changed meaning",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("logs lack %q:\n%s", want, out)
		}
	}
	for _, not := range []string{"sq-phrase", "sq-filter", "sq-broken"} {
		if strings.Contains(out, not) {
			t.Errorf("logs name %s:\n%s", not, out)
		}
	}
	if ok, err := cat.FreeTextChecked(ctx); err != nil || !ok {
		t.Fatalf("marker = %v, %v", ok, err)
	}
	logs.Reset()
	if err := checkFreeText(ctx, cat, logger, now); err != nil {
		t.Fatal(err)
	}
	if logs.Len() != 0 {
		t.Errorf("second start logged:\n%s", logs.String())
	}
}
