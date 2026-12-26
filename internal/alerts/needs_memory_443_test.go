package alerts

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/query"
)

// unopened443 answers every open segment as needing more memory to open.
type unopened443 struct{}

func (unopened443) QueryActive(context.Context, string, string, ...any) (*sql.Rows, bool, error) {
	return nil, true, diskspace.NeedsMemoryError{Advice: "raise memory_limits.duckdb above 128MB"}
}

func (unopened443) CountActive(context.Context, string, string, ...any) (int64, bool, error) {
	return 0, true, diskspace.NeedsMemoryError{Advice: "raise memory_limits.duckdb above 128MB"}
}

// #443: an alert whose range covers an hour that needs more memory to
// open does not take its events for zero: a "below" alert keeps its state
// and its check fails with the reason.
func TestEvaluator443_HourThatNeedsMemory(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	now := time.Date(2026, 12, 8, 10, 30, 0, 0, time.UTC)
	hour := now.Truncate(time.Hour)
	if err := c.InsertSegment(ctx, catalog.Segment{ID: "202612081000", State: catalog.StateActive, TimeStart: hour, TimeEnd: hour.Add(time.Hour), CreatedAt: hour}); err != nil {
		t.Fatal(err)
	}
	rcv := newReceiver(t)
	addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: true, Comparator: "below", Threshold: 50, Window: "5m", Delivery: DeliveryWebhook, Target: rcv.srv.URL})
	e := newTestEvaluator(c, query.NewExecutor(c, unopened443{}, nil), &now)
	_ = e.CheckAll(ctx)
	if ev := rcv.events(); len(ev) != 0 {
		t.Errorf("notified with an hour missing: %v", ev)
	}
	a, err := c.GetAlert(ctx, "sq-1")
	if err != nil {
		t.Fatal(err)
	}
	if a.State == catalog.AlertStateTriggered {
		t.Errorf("state %s with an hour missing", a.State)
	}
	if got := a.LastError; !strings.Contains(got, "202612081000") || !strings.Contains(got, "memory_limits.duckdb above 128MB") || strings.Contains(got, "disk") {
		t.Errorf("last error %q, want the hour and the setting to raise", got)
	}
}
