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
	// Unavailable lists the open segments skipped (#144).
	Unavailable []string
}

// Histogram counts matching events per bucket. The time range, filter
// and search are validated and compiled exactly as Count does them;
// buckets with no events are filled with zero counts. Sort, limit,
// cursor and facets on the request are ignored.
func (e *Executor) Histogram(ctx context.Context, req Request) (HistogramResult, error) {
	ctx, un := WithUnavailable(ctx)
	out, err := e.histogram(ctx, req)
	out.Unavailable = un.IDs()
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
	if req.Filter != nil {
		if err := Validate(req.Filter); err != nil {
			if IsFilterTooDeep(err) {
				return HistogramResult{}, err
			}
			return HistogramResult{}, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
		}
	}
	from, to := req.From.UTC(), req.To.UTC()
	where, err := newSegmentWhere(req.Filter, e.promotedSnapshot(), []Compiled{{
		SQL:  `"timestamp" >= ? AND "timestamp" <= ?`,
		Args: []any{from, to},
	}}, CompileSearch(req.Search))
	if err != nil {
		return HistogramResult{}, err
	}

	segs, err := e.cat.SegmentsInRange(ctx, from, to)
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
	for _, s := range segs {
		if err := e.histogramSegment(ctx, s, where, ivMs, func(b, n int64) {
			i := b - first
			if i >= int64(len(counts)) {
				i = int64(len(counts)) - 1
			}
			if i >= 0 {
				counts[i] += n
			}
		}); err != nil {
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
// with each (bucket index, count) row. The bucket index is the event's
// epoch milliseconds divided by the interval.
func (e *Executor) histogramSegment(ctx context.Context, s catalog.Segment, w *segmentWhere, ivMs int64, add func(b, n int64)) error {
	release := e.acquireSegment(s.ID)
	defer release()
	// Concatenated rather than formatted: the WHERE clause can hold a
	// literal %.
	sqlFor := func(src string, where Compiled) string {
		return fmt.Sprintf(`SELECT epoch_ms("timestamp") // %d AS b, COUNT(*) FROM `, ivMs) + src +
			" WHERE " + where.SQL + " GROUP BY b"
	}
	var rows *sql.Rows
	if s.State == catalog.StateActive {
		if e.active == nil {
			return nil
		}
		where, err := w.forLayout(nil)
		if err != nil {
			return err
		}
		r, open, err := e.active.QueryActive(ctx, s.ID, sqlFor("events", where), where.Args...)
		if err != nil && skipUnavailable(ctx, s.ID, err) {
			return nil
		}
		if err != nil || !open {
			return err
		}
		rows = r
	} else {
		if !s.LocalPath.Valid {
			return nil
		}
		conn, err := duckdb.Open(ctx, "", "")
		if err != nil {
			return fmt.Errorf("opening sealed reader: %w", err)
		}
		defer conn.Close()
		where, err := e.sealedWhere(ctx, conn, s, w)
		if err != nil {
			return err
		}
		src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(s.LocalPath.String))
		r, err := conn.DB().QueryContext(ctx, sqlFor(src, where), where.Args...)
		if err != nil {
			return err
		}
		rows = r
	}
	defer rows.Close()
	for rows.Next() {
		var b, n int64
		if err := rows.Scan(&b, &n); err != nil {
			return fmt.Errorf("scanning histogram row: %w", err)
		}
		add(b, n)
	}
	return rows.Err()
}
