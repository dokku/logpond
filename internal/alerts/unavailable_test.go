package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// #144: a count that skipped an open segment unavailable while the disk
// is full fails the evaluation: the alert keeps its state and sends
// nothing, for an above and a below alert. #173: so does a sealed
// segment skipped as too large to read.
func TestEvaluator_UnavailableSegmentKeepsState(t *testing.T) {
	for _, tc := range []struct{ comparator, reason string }{
		{"above", "unavailable"}, {"below", "unavailable"}, {"above", "too_large"}, {"below", "too_large"},
	} {
		comparator := tc.comparator
		t.Run(comparator+"/"+tc.reason, func(t *testing.T) {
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
			if tc.reason == "too_large" {
				counter.tooLarge = "202612080900"
			} else {
				counter.unavailable = "202612081000"
			}
			_ = e.CheckAll(ctx)
			if ev := rcv.events(); len(ev) != 0 {
				t.Fatalf("notified with an unavailable segment: %v", ev)
			}
			a, _ := c.GetAlert(ctx, "sq-1")
			if a.State == catalog.AlertStateTriggered {
				t.Fatalf("state %s after a check with an unavailable segment", a.State)
			}
			counter.unavailable, counter.tooLarge = "", ""
			now = now.Add(time.Minute)
			_ = e.CheckAll(ctx)
			if ev := rcv.events(); len(ev) != 1 || ev[0] != EventTriggered {
				t.Fatalf("after the segment is back: %v", ev)
			}
		})
	}
}
