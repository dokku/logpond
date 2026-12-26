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

// The first start after #143 logs each saved query with a free-text
// term that holds a quote or a backslash, once: a second start logs
// nothing.
func TestCheckBodySplit_LogsOnce(t *testing.T) {
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for _, sq := range []catalog.SavedQuery{
		{ID: "sq-edge", Name: "message edge", QueryJSON: `{"q":"\"message\\\":\\\"Conn\""}`},
		{ID: "sq-escape", Name: "escaped newline", QueryJSON: `{"search":"\"one\\\\ntwo\""}`},
		{ID: "sq-words", Name: "two words", QueryJSON: `{"q":"connection refused"}`},
		{ID: "sq-phrase", Name: "a phrase", QueryJSON: `{"q":"\"connection refused\""}`},
		{ID: "sq-broken", Name: "not json", QueryJSON: `{`},
	} {
		sq.CreatedAt = now
		if err := cat.InsertSavedQuery(ctx, sq); err != nil {
			t.Fatal(err)
		}
	}
	if err := cat.UpsertAlert(ctx, catalog.AlertRule{SavedQueryID: "sq-edge", Enabled: true, Comparator: "above", Threshold: 1, Window: "5m", Delivery: "webhook", Target: "http://example.invalid"}, now); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	if err := checkBodySplit(ctx, cat, logger, now); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	if lines := strings.Split(strings.TrimSpace(out), "\n"); len(lines) != 3 {
		t.Fatalf("logged %d lines, want 2 queries and a total:\n%s", len(lines), out)
	}
	for _, want := range []string{
		`saved_query_id=sq-edge name="message edge" alert_enabled=true`,
		`saved_query_id=sq-escape name="escaped newline" alert_enabled=false`,
		"2 saved queries hold free text that may match differently",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("logs lack %q:\n%s", want, out)
		}
	}
	for _, not := range []string{"sq-words", "sq-phrase", "sq-broken"} {
		if strings.Contains(out, not) {
			t.Errorf("logs name %s:\n%s", not, out)
		}
	}
	if ok, err := cat.StartupCheckDone(ctx, catalog.StartupCheckBodySplit); err != nil || !ok {
		t.Fatalf("marker = %v, %v", ok, err)
	}
	if ok, err := cat.StartupCheckDone(ctx, "another check"); err != nil || ok {
		t.Fatalf("another check's marker = %v, %v", ok, err)
	}
	logs.Reset()
	if err := checkBodySplit(ctx, cat, logger, now); err != nil {
		t.Fatal(err)
	}
	if logs.Len() != 0 {
		t.Errorf("second start logged:\n%s", logs.String())
	}
}
