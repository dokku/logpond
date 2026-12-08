package query_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// TestExecutor_Stream reads a sealed and an active segment newest first,
// stops at the limit, and stops when the callback fails.
func TestExecutor_Stream(t *testing.T) {
	ctx := context.Background()
	exec, mgr, _, advance := newFixture(t)

	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	if err := mgr.Flush(ctx, []ingest.Event{
		mkEvent(t, "2026-05-12T13:30:00Z", "api", "info", "s1", nil),
		mkEvent(t, "2026-05-12T13:40:00Z", "api", "error", "s2", nil),
	}); err != nil {
		t.Fatalf("flush: %v", err)
	}
	advance(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	if err := mgr.Flush(ctx, []ingest.Event{
		mkEvent(t, "2026-05-12T14:01:00Z", "api", "info", "a1", map[string]any{"k": 1}),
		mkEvent(t, "2026-05-12T14:02:00Z", "worker", "info", "a2", nil),
	}); err != nil {
		t.Fatalf("flush: %v", err)
	}

	base := query.Request{
		From:  time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC),
		To:    time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
		Limit: 10,
	}
	collect := func(req query.Request, cols query.StreamColumns) []query.ResultEvent {
		t.Helper()
		var out []query.ResultEvent
		n, err := exec.Stream(ctx, req, cols, func(ev query.ResultEvent) error {
			out = append(out, ev)
			return nil
		})
		if err != nil {
			t.Fatalf("stream: %v", err)
		}
		if n != len(out) {
			t.Fatalf("n = %d, callbacks = %d", n, len(out))
		}
		return out
	}

	got := collect(base, query.StreamAll)
	var msgs []string
	for _, ev := range got {
		msgs = append(msgs, ev.Message.String)
	}
	if want := "a2 a1 s2 s1"; strings.Join(msgs, " ") != want {
		t.Errorf("order = %q, want %q", strings.Join(msgs, " "), want)
	}
	if got[1].Attributes != `{"k":1}` || got[1].Raw == "" || got[1].Service.String != "api" {
		t.Errorf("row = %+v", got[1])
	}

	asc := base
	asc.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}}
	asc.Limit = 3
	got = collect(asc, query.StreamAttributes)
	if len(got) != 3 || !got[0].Timestamp.Equal(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)) {
		t.Errorf("asc limited = %+v", got)
	}
	if got[0].Message.Valid || got[0].Raw != "" {
		t.Errorf("attributes-only row has other columns: %+v", got[0])
	}

	stop := errors.New("stop")
	calls := 0
	n, err := exec.Stream(ctx, base, query.StreamAll, func(query.ResultEvent) error {
		calls++
		return stop
	})
	if !errors.Is(err, stop) || n != 0 || calls != 1 {
		t.Errorf("callback error: n=%d calls=%d err=%v", n, calls, err)
	}

	bad := base
	bad.To = bad.From
	if _, err := exec.Stream(ctx, bad, query.StreamAll, func(query.ResultEvent) error { return nil }); !errors.Is(err, query.ErrInvalidTimeRange) {
		t.Errorf("reversed range err = %v", err)
	}
}
