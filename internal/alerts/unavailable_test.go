package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// #144: a count that skipped an open segment unavailable while the disk
// is full fails the evaluation: the alert keeps its state and sends
// nothing, for an above and a below alert.
func TestEvaluator_UnavailableSegmentKeepsState(t *testing.T) {
	for _, comparator := range []string{"above", "below"} {
		t.Run(comparator, func(t *testing.T) {
			ctx := context.Background()
			c := openCatalog(t)
			rcv := newReceiver(t)
			addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: true, Comparator: comparator, Threshold: 50, Window: "5m",
				Delivery: DeliveryWebhook, Target: rcv.srv.URL})
			counter := &fakeCounter{}
			now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
			e := newTestEvaluator(c, counter, &now)
			// A count that would change the state if it were trusted.
			counter.set(map[string]int64{"above": 73, "below": 3}[comparator])
			counter.unavailable = "202612081000"
			_ = e.CheckAll(ctx)
			if ev := rcv.events(); len(ev) != 0 {
				t.Fatalf("notified with an unavailable segment: %v", ev)
			}
			a, _ := c.GetAlert(ctx, "sq-1")
			if a.State == catalog.AlertStateTriggered {
				t.Fatalf("state %s after a check with an unavailable segment", a.State)
			}
			counter.unavailable = ""
			now = now.Add(time.Minute)
			_ = e.CheckAll(ctx)
			if ev := rcv.events(); len(ev) != 1 || ev[0] != EventTriggered {
				t.Fatalf("after the segment is back: %v", ev)
			}
		})
	}
}
