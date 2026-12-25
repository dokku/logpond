package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/query"
)

// #159: the rules preview's stored sample, read with an ordinary search
// (the executor is only called; nothing in internal/query changes).

// sampleRunner is the part of the query executor the sampler uses.
type sampleRunner interface {
	Run(ctx context.Context, req query.Request) (query.Response, error)
}

// extractSampler finds a source's latest stored events.
type extractSampler struct {
	exec sampleRunner
	// maxRange is query.max_time_range; a window is never wider.
	maxRange time.Duration
	metrics  *metrics.Metrics
	// logger gets a failed search: the source and the error, never a
	// sample (the filter holds only the source name).
	logger *slog.Logger
	now    func() time.Time
}

func newExtractSampler(exec sampleRunner, maxRange time.Duration, m *metrics.Metrics) *extractSampler {
	return &extractSampler{exec: exec, maxRange: maxRange, metrics: m, now: time.Now}
}

func (s *extractSampler) window(name string) time.Duration {
	d := 24 * time.Hour
	if name == extraction.Window7d {
		d = 7 * 24 * time.Hour
	}
	if s.maxRange > 0 && d > s.maxRange {
		d = s.maxRange
	}
	return d
}

// search runs one search for the source's newest n events at or before
// to, inside the window. Only each event's raw line, cut to maxRaw
// bytes, and its timestamp outlive the call.
func (s *extractSampler) search(ctx context.Context, source string, n, maxRaw int, to time.Time, window string) ([]extraction.Sample, error) {
	start := time.Now()
	resp, err := s.exec.Run(ctx, query.Request{
		From:         to.Add(-s.window(window)),
		To:           to,
		Filter:       query.Leaf{Field: "source", Op: query.OpEq, Value: source, CaseSensitive: true},
		Sort:         []query.SortKey{{Field: "timestamp", Order: "desc"}},
		Limit:        n,
		MaxTimeRange: s.maxRange,
		Form:         query.FormAPI,
		DisplayLimit: int64(maxRaw),
	})
	if s.metrics != nil && ctx.Err() == nil {
		s.metrics.QueryDuration.Observe(time.Since(start).Seconds())
	}
	if err != nil {
		if s.logger != nil && ctx.Err() == nil {
			s.logger.Warn("extraction rules preview: the stored search failed", "source", source, "err", err)
		}
		return nil, err
	}
	out := make([]extraction.Sample, 0, len(resp.Events))
	for _, ev := range resp.Events {
		// A line the display limit cut can't be extracted again; its
		// text is dropped here. The message and the attributes are not
		// kept either: the preview reads the raw line only.
		if ev.Cut.Raw > 0 || ev.RawBytes > int64(len(ev.Raw)) {
			out = append(out, extraction.Sample{Timestamp: ev.Timestamp, TooLarge: true})
			continue
		}
		out = append(out, extraction.Sample{Raw: ev.Raw, Timestamp: ev.Timestamp})
	}
	switch {
	case len(resp.Unavailable) > 0:
		return out, extraction.ErrSamplesUnavailable
	case len(resp.TooLarge) > 0:
		return out, extraction.ErrSamplesTooLarge
	}
	return out, nil
}

// Latest implements extraction.Sampler.
func (s *extractSampler) Latest(ctx context.Context, source string, n, maxRaw int, pin extraction.SamplePin) ([]extraction.Sample, extraction.SamplePin, error) {
	if !pin.IsZero() {
		out, err := s.search(ctx, source, n, maxRaw, pin.To, pin.Window)
		return out, pin, err
	}
	to := s.now().UTC()
	out, err := s.search(ctx, source, n, maxRaw, to, extraction.Window24h)
	if err != nil && len(out) == 0 {
		return nil, extraction.SamplePin{To: to, Window: extraction.Window24h}, err
	}
	if len(out) >= n {
		return out, extraction.SamplePin{To: to, Window: extraction.Window24h}, err
	}
	// Fewer than asked for in the last day: look at the last 7 days.
	wide, werr := s.search(ctx, source, n, maxRaw, to, extraction.Window7d)
	if werr != nil && len(wide) == 0 {
		return out, extraction.SamplePin{To: to, Window: extraction.Window24h}, werr
	}
	if len(wide) == 0 {
		return nil, extraction.SamplePin{To: to, Window: extraction.WindowNone}, werr
	}
	return wide, extraction.SamplePin{To: to, Window: extraction.Window7d}, werr
}
