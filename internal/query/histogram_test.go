package query_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
)

func TestHistogramInterval(t *testing.T) {
	base := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	cases := []struct {
		span time.Duration
		want time.Duration
	}{
		{time.Second, time.Second},
		{time.Minute, time.Second},
		{5 * time.Minute, 5 * time.Second},
		{15 * time.Minute, 15 * time.Second},
		{time.Hour, time.Minute},
		{90 * time.Minute, 2 * time.Minute},
		{6 * time.Hour, 10 * time.Minute},
		{24 * time.Hour, 30 * time.Minute},
		{7 * 24 * time.Hour, 3 * time.Hour},
		{30 * 24 * time.Hour, 12 * time.Hour},
		{1800 * 24 * time.Hour, 30 * 24 * time.Hour},
		{3650 * 24 * time.Hour, 90 * 24 * time.Hour},
	}
	for _, c := range cases {
		got := query.HistogramInterval(base, base.Add(c.span))
		if got != c.want {
			t.Errorf("span %s: interval = %s, want %s", c.span, got, c.want)
		}
		if n := c.span / got; n > query.HistogramMaxBuckets {
			t.Errorf("span %s: %d whole intervals, want at most %d", c.span, n, query.HistogramMaxBuckets)
		}
	}
}

// histogramFixture writes events into a sealed 13:00 segment and the
// active 14:00 segment.
func histogramFixture(t *testing.T) *query.Executor {
	t.Helper()
	ctx := context.Background()
	exec, mgr, _, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	if err := mgr.Flush(ctx, []ingest.Event{
		mkEvent(t, "2026-05-12T13:50:10Z", "api", "info", "alpha", nil),
		mkEvent(t, "2026-05-12T13:50:20Z", "api", "error", "beta refused", nil),
		mkEvent(t, "2026-05-12T13:52:00Z", "worker", "error", "gamma refused", nil),
	}); err != nil {
		t.Fatalf("flush: %v", err)
	}
	advance(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	if err := mgr.Flush(ctx, []ingest.Event{
		mkEvent(t, "2026-05-12T14:01:30Z", "api", "error", "delta refused", nil),
		mkEvent(t, "2026-05-12T14:01:31Z", "api", "info", "epsilon", nil),
		mkEvent(t, "2026-05-12T14:04:59Z", "worker", "info", "zeta", nil),
	}); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return exec
}

func TestHistogram_BucketsAcrossSealedAndActive(t *testing.T) {
	exec := histogramFixture(t)
	from := time.Date(2026, 5, 12, 13, 49, 30, 0, time.UTC)
	to := time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	res, err := exec.Histogram(context.Background(), query.Request{From: from, To: to, MaxTimeRange: 24 * time.Hour})
	if err != nil {
		t.Fatalf("histogram: %v", err)
	}
	// A 15m30s range buckets by 30s, aligned to the minute: the first
	// bucket (13:49:30) is whole, the last ends at 14:05.
	if res.Interval != 30*time.Second {
		t.Fatalf("interval = %s, want 30s", res.Interval)
	}
	if len(res.Buckets) != 31 {
		t.Fatalf("buckets = %d, want 31", len(res.Buckets))
	}
	if !res.Buckets[0].Start.Equal(from) || !res.Buckets[30].End.Equal(to) {
		t.Errorf("edges = %s .. %s, want %s .. %s", res.Buckets[0].Start, res.Buckets[30].End, from, to)
	}
	want := map[string]int64{
		"13:50:00": 2, // 13:50:10 and 13:50:20
		"13:52:00": 1,
		"14:01:30": 2,
		"14:04:30": 1,
	}
	var total int64
	for i, b := range res.Buckets {
		if i > 0 && !b.Start.Equal(res.Buckets[i-1].End) {
			t.Errorf("bucket %d starts at %s, previous ends at %s", i, b.Start, res.Buckets[i-1].End)
		}
		if got, w := b.Count, want[b.Start.Format("15:04:05")]; got != w {
			t.Errorf("bucket %s count = %d, want %d", b.Start.Format("15:04:05"), got, w)
		}
		total += b.Count
	}
	if total != 6 || res.Total != 6 {
		t.Errorf("total = %d (sum %d), want 6", res.Total, total)
	}
}

func TestHistogram_ClipsPartialEdgeBuckets(t *testing.T) {
	exec := histogramFixture(t)
	from := time.Date(2026, 5, 12, 13, 50, 15, 0, time.UTC)
	to := time.Date(2026, 5, 12, 13, 52, 10, 0, time.UTC)
	res, err := exec.Histogram(context.Background(), query.Request{From: from, To: to, MaxTimeRange: 24 * time.Hour})
	if err != nil {
		t.Fatalf("histogram: %v", err)
	}
	// 115s by 2s buckets: 13:50:14 is the aligned edge before `from`.
	if res.Interval != 2*time.Second {
		t.Fatalf("interval = %s, want 2s", res.Interval)
	}
	first, last := res.Buckets[0], res.Buckets[len(res.Buckets)-1]
	if !first.Start.Equal(from) || !first.End.Equal(from.Add(time.Second)) {
		t.Errorf("first bucket = %s .. %s, want clipped to %s", first.Start, first.End, from)
	}
	if !last.End.Equal(to) || !last.Start.Equal(to) && !last.Start.Equal(to.Add(-2*time.Second)) {
		t.Errorf("last bucket = %s .. %s, want to end at %s", last.Start, last.End, to)
	}
	if res.Total != 2 { // 13:50:20 and 13:52:00
		t.Errorf("total = %d, want 2", res.Total)
	}
}

// The histogram runs the same filter and search as the search: its
// total equals Count and the number of events Run returns.
func TestHistogram_FilterParityWithSearch(t *testing.T) {
	exec := histogramFixture(t)
	ctx := context.Background()
	from := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	to := time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC)
	for _, q := range []string{"", "level:error", "service:api", "refused", "-service:worker level:error", "service:nope"} {
		req := query.Request{From: from, To: to, MaxTimeRange: 24 * time.Hour, Limit: 1000}
		if q != "" {
			pres, err := parser.Parse(q)
			if err != nil {
				t.Fatalf("parse %q: %v", q, err)
			}
			req.Filter, req.Search = pres.Filter, pres.Search
		}
		hist, err := exec.Histogram(ctx, req)
		if err != nil {
			t.Fatalf("%q: histogram: %v", q, err)
		}
		run, err := exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("%q: run: %v", q, err)
		}
		count, _, _, _, err := exec.Count(ctx, req, 10001)
		if err != nil {
			t.Fatalf("%q: count: %v", q, err)
		}
		if hist.Total != int64(len(run.Events)) || hist.Total != count {
			t.Errorf("%q: histogram total = %d, run = %d, count = %d", q, hist.Total, len(run.Events), count)
		}
		// Every event lands in the bucket that covers its timestamp.
		for _, ev := range run.Events {
			found := false
			for _, b := range hist.Buckets {
				if !ev.Timestamp.Before(b.Start) && ev.Timestamp.Before(b.End) && b.Count > 0 {
					found = true
				}
			}
			if !found {
				t.Errorf("%q: event at %s is in no non-empty bucket", q, ev.Timestamp)
			}
		}
	}
}

func TestHistogram_EmptyRangeIsAllZero(t *testing.T) {
	exec := histogramFixture(t)
	from := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	res, err := exec.Histogram(context.Background(), query.Request{From: from, To: from.Add(time.Hour), MaxTimeRange: 24 * time.Hour})
	if err != nil {
		t.Fatalf("histogram: %v", err)
	}
	if len(res.Buckets) != 60 || res.Total != 0 {
		t.Fatalf("buckets = %d, total = %d, want 60 empty buckets", len(res.Buckets), res.Total)
	}
	for _, b := range res.Buckets {
		if b.Count != 0 {
			t.Fatalf("bucket %s count = %d, want 0", b.Start, b.Count)
		}
	}
}

func TestHistogram_EventOnEndEdgeCountsInLastBucket(t *testing.T) {
	exec := histogramFixture(t)
	from := time.Date(2026, 5, 12, 13, 50, 0, 0, time.UTC)
	to := time.Date(2026, 5, 12, 13, 52, 0, 0, time.UTC) // an event sits exactly here
	res, err := exec.Histogram(context.Background(), query.Request{From: from, To: to, MaxTimeRange: 24 * time.Hour})
	if err != nil {
		t.Fatalf("histogram: %v", err)
	}
	last := res.Buckets[len(res.Buckets)-1]
	if !last.End.Equal(to) || last.Count != 1 || res.Total != 3 {
		t.Errorf("last bucket = %+v, total = %d; want the 13:52:00 event in the last bucket and total 3", last, res.Total)
	}
}

func TestHistogram_Errors(t *testing.T) {
	exec := histogramFixture(t)
	ctx := context.Background()
	at := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	if _, err := exec.Histogram(ctx, query.Request{From: at, To: at}); !errors.Is(err, query.ErrInvalidTimeRange) {
		t.Errorf("empty range: err = %v, want ErrInvalidTimeRange", err)
	}
	if _, err := exec.Histogram(ctx, query.Request{From: at, To: at.Add(48 * time.Hour), MaxTimeRange: 24 * time.Hour}); !errors.Is(err, query.ErrTimeRangeTooLarge) {
		t.Errorf("long range: err = %v, want ErrTimeRangeTooLarge", err)
	}
	bad := query.Leaf{Field: "nope", Op: query.OpEq, Value: "x"}
	if _, err := exec.Histogram(ctx, query.Request{From: at, To: at.Add(time.Hour), Filter: bad}); !errors.Is(err, query.ErrInvalidFilter) {
		t.Errorf("bad filter: err = %v, want ErrInvalidFilter", err)
	}
}
