package query

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Event-count histogram (PRD §7.12.5, §13.26): matching events counted
// per time bucket across the request's range, with the same filter and
// free-text search as Run and Count.

// HistogramMaxBuckets bounds how many whole intervals fit in the range.
// The interval is the smallest step of histogramIntervals that keeps the
// range within this many intervals, so a range gets roughly 30 to 60
// buckets. Bucket edges are aligned to the interval, so a range that does
// not start on an edge gets one more, partial, bucket.
const HistogramMaxBuckets = 60

// histogramIntervals are the bucket widths, from one second to 30 days.
var histogramIntervals = []time.Duration{
	time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second, 15 * time.Second, 30 * time.Second,
	time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute,
	time.Hour, 2 * time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour,
	24 * time.Hour, 2 * 24 * time.Hour, 7 * 24 * time.Hour, 14 * 24 * time.Hour, 30 * 24 * time.Hour,
}

// HistogramInterval picks the bucket width for a range: the smallest
// interval that splits it into at most HistogramMaxBuckets intervals.
// Ranges longer than 60 times the largest step use whole multiples of it.
func HistogramInterval(from, to time.Time) time.Duration {
	span := to.Sub(from)
	for _, iv := range histogramIntervals {
		if span <= iv*HistogramMaxBuckets {
			return iv
		}
	}
	largest := histogramIntervals[len(histogramIntervals)-1]
	n := (span + largest*HistogramMaxBuckets - 1) / (largest * HistogramMaxBuckets)
	return largest * n
}

// HistogramBucket is one bucket. Start and End are clipped to the
// request's range, so the first and last bucket can be partial.
type HistogramBucket struct {
	Start time.Time
	End   time.Time
	Count int64
}

// HistogramResult is the executor output for Histogram.
type HistogramResult struct {
	From       time.Time
	To         time.Time
	Interval   time.Duration
	Buckets    []HistogramBucket
	Total      int64
	DurationMs int64
	// Unavailable lists the segments skipped as unreadable (#144), and
	// WrongColumns why, as in Response (#411).
	Unavailable  []string
	WrongColumns map[string]string
	// TooLarge lists the sealed segments skipped as too large (#173).
	TooLarge []TooLargeSegment
}

// Histogram counts matching events per bucket. The time range, filter
// and search are validated and compiled exactly as Count does them;
// buckets with no events are filled with zero counts. Sort, limit,
// cursor and facets on the request are ignored.
func (e *Executor) Histogram(ctx context.Context, req Request) (HistogramResult, error) {
	ctx, un := WithUnavailable(ctx)
	ctx, done := e.withSession(ctx)
	defer done()
	out, err := e.histogram(ctx, req)
	err = e.openOOM(ctx, err)
	out.Unavailable, out.WrongColumns = un.IDs(), un.WrongColumns()
	out.TooLarge = un.TooLarge()
	return out, err
}

func (e *Executor) histogram(ctx context.Context, req Request) (HistogramResult, error) {
	start := time.Now()
	if !req.To.After(req.From) {
		return HistogramResult{}, ErrInvalidTimeRange
	}
	if req.MaxTimeRange > 0 && req.To.Sub(req.From) > req.MaxTimeRange {
		return HistogramResult{}, ErrTimeRangeTooLarge
	}
	if err := e.checkRequest(ctx, req); err != nil {
		return HistogramResult{}, err
	}
	from, to := req.From.UTC(), req.To.UTC()
	where, err := newSegmentWhere(req.Filter, e.promotedSnapshot(), []Compiled{timeSpan(from, to)}, req.Search)
	if err != nil {
		return HistogramResult{}, err
	}

	segs, release, err := e.segmentsFor(ctx, from, to)
	defer release()
	if err != nil {
		return HistogramResult{}, fmt.Errorf("listing segments: %w", err)
	}

	iv := HistogramInterval(from, to)
	ivMs := iv.Milliseconds()
	first := from.UnixMilli() / ivMs
	// "timestamp" <= to is inclusive, so an event exactly on the end
	// edge lands in the bucket that starts there; fold it into the one
	// before so the strip never ends with a zero-width bucket.
	last := (to.UnixMilli() - 1) / ivMs
	counts := make([]int64, last-first+1)
	add := func(b, n int64) {
		i := b - first
		if i >= int64(len(counts)) {
			i = int64(len(counts)) - 1
		}
		if i >= 0 {
			counts[i] += n
		}
	}
	// #130: sealed segments answered from stored counts.
	plan := e.newCountsPlan(ctx, req, from, to, iv, segs)
	for _, s := range segs {
		if plan != nil {
			done, err := plan.segment(ctx, s, add)
			if err != nil {
				return HistogramResult{}, fmt.Errorf("segment %s: %w", s.ID, err)
			}
			if done {
				continue
			}
		}
		if s.State != catalog.StateActive && s.LocalPath.Valid {
			e.hcounts.observe(HistogramPathScanned)
		}
		if err := e.histogramSegment(ctx, s, where, ivMs, add); err != nil {
			return HistogramResult{}, fmt.Errorf("segment %s: %w", s.ID, err)
		}
	}

	out := HistogramResult{From: from, To: to, Interval: iv, Buckets: make([]HistogramBucket, len(counts))}
	for i, n := range counts {
		bs := time.UnixMilli((first + int64(i)) * ivMs).UTC()
		be := bs.Add(iv)
		if bs.Before(from) {
			bs = from
		}
		if be.After(to) {
			be = to
		}
		out.Buckets[i] = HistogramBucket{Start: bs, End: be, Count: n}
		out.Total += n
	}
	out.DurationMs = time.Since(start).Milliseconds()
	return out, nil
}

// histogramSegment runs the bucket GROUP BY on one segment and calls add
// with each (bucket index, count) row once the statement has succeeded,
// so a failed statement adds nothing (#173). The bucket index is the
// event's epoch milliseconds divided by the interval.
func (e *Executor) histogramSegment(ctx context.Context, s catalog.Segment, w *segmentWhere, ivMs int64, add func(b, n int64)) error {
	return e.histogramSegmentWith(ctx, s, w, ivMs, add, true)
}

// histogramSegmentWith is histogramSegment; useMatch false skips the
// match cache (#269), for statements whose range no entry has: the edge
// minutes of a histogram from stored counts (#130).
func (e *Executor) histogramSegmentWith(ctx context.Context, s catalog.Segment, w *segmentWhere, ivMs int64, add func(b, n int64), useMatch bool) error {
	// Concatenated rather than formatted: the WHERE clause can hold a
	// literal %.
	sqlFor := func(src string, layout Layout, where Compiled) (string, []any) {
		from, args := layout.filtered(src, where)
		return fmt.Sprintf(`SELECT %s // %d AS b, COUNT(*) FROM `, duckdb.EpochMsSQL, ivMs) + from + " GROUP BY 1", args
	}
	collect := func(rows *sql.Rows) (map[int64]int64, error) {
		got := map[int64]int64{}
		for rows.Next() {
			var b, n int64
			if err := rows.Scan(&b, &n); err != nil {
				return nil, fmt.Errorf("scanning histogram row: %w", err)
			}
			got[b] += n
		}
		return got, rows.Err()
	}
	var got map[int64]int64
	if s.State == catalog.StateActive {
		release := e.acquireSegment(s.ID)
		defer release()
		if e.active == nil {
			return nil
		}
		where, err := w.forLayout(openLayout)
		if err != nil {
			return err
		}
		sqlText, args := sqlFor("events", openLayout, where)
		r, open, err := e.openQuery(ctx, s.ID, sqlText, args...)
		if err != nil && skipUnavailable(ctx, s.ID, err) {
			return nil
		}
		if err != nil || !open {
			return err
		}
		defer r.Close()
		if got, err = collect(r); err != nil {
			return err
		}
	} else {
		if !s.LocalPath.Valid {
			return nil
		}
		if useMatch {
			if used, err := e.matchHistogram(ctx, s, w, ivMs, add); used || err != nil {
				return err
			}
		}
		err := e.runSealed(ctx, sealedStmt{
			seg: s, form: formHistogram, agg: true,
			reads: w.reads, where: w.forLayout,
			run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
				where, err := w.forLayout(f.layout)
				if err != nil {
					return false, err
				}
				sqlText, args := sqlFor(f.source(seg.LocalPath.String), f.layout, where)
				r, err := conn.QueryContext(ctx, sqlText, args...)
				if err != nil {
					return false, err
				}
				defer r.Close()
				got, err = collect(r)
				return false, err
			},
		})
		if err != nil {
			if skipSealed(ctx, err) {
				return nil
			}
			return err
		}
	}
	for b, n := range got {
		add(b, n)
	}
	return nil
}
