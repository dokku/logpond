package alerts

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
)

// brokenCounter fails as DuckDB does, with SQL and a path.
type brokenCounter struct{}

func (brokenCounter) Count(context.Context, query.Request, int) (int64, bool, int, int64, error) {
	return 0, false, 0, 0, errors.New("Binder Error: SELECT boom FROM '/data/x.parquet'")
}

// An alert whose saved query is refused, or fails in the database, shows
// a clear error and the loop goes on to the others (#416).
func TestEvaluator_RefusedFilters416(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 30, 0, 0, time.UTC)
	cat, mgr, exec := realFixture(t, now)
	flushEvents(t, mgr, now, 40)
	ctx := context.Background()
	check := func(counter Counter, queries map[string]string) (map[string]catalog.SavedQueryAlert, string) {
		var log bytes.Buffer
		for id, q := range queries {
			_ = cat.InsertSavedQuery(ctx, catalog.SavedQuery{ID: id, Name: id, QueryJSON: q})
			if err := cat.UpsertAlert(ctx, catalog.AlertRule{SavedQueryID: id, Enabled: true, Comparator: "above",
				Threshold: 5000, Window: "1h", Delivery: DeliveryWebhook, Target: "http://127.0.0.1:1/"}, now); err != nil {
				t.Fatal(err)
			}
		}
		e := New(Options{Catalog: cat, Counter: counter, MaxTimeRange: 7 * 24 * time.Hour, WebhookTimeout: 100 * time.Millisecond,
			RetryBackoff: time.Millisecond, Now: func() time.Time { return now }, Logger: slog.New(slog.NewTextHandler(&log, nil))})
		if err := e.CheckAll(ctx); err != nil {
			t.Fatal(err)
		}
		out := map[string]catalog.SavedQueryAlert{}
		for id := range queries {
			a, err := cat.GetAlert(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			out[id] = a
		}
		return out, log.String()
	}
	got, _ := check(exec, map[string]string{
		"type": `{"filter":{"field":"service","op":"gt","value":5}}`,
		"size": `{"search":"` + strings.Repeat("a ", query.MaxConditions+1) + `"}`,
		"good": `{"q":"service:web"}`,
	})
	for id, want := range map[string]string{"type": "takes a quoted value", "size": "at most 1000 are allowed", "good": ""} {
		if e := got[id].LastError; (want == "") != (e == "") || !strings.Contains(e, want) {
			t.Errorf("%s: last error %q, want %q", id, e, want)
		}
	}
	got, log := check(brokenCounter{}, map[string]string{"broken": `{"q":"a"}`})
	if e := got["broken"].LastError; strings.Contains(e, "boom") || !strings.Contains(e, "the server log has the details") {
		t.Errorf("last error %q", e)
	}
	if !strings.Contains(log, "SELECT boom") {
		t.Errorf("not logged: %s", log)
	}
}
