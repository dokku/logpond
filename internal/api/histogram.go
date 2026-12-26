package api

import (
	"net/http"
	"time"

	"github.com/dokku/logpond/internal/query"
	"github.com/go-chi/chi/v5"
)

// POST /api/query/histogram (PRD §13.26): matching event counts per
// time bucket, for the event-count histogram (§7.12.5).

func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Post("/api/query/histogram", s.handleQueryHistogram)
	})
}

type histogramResponse struct {
	TimeRange  timeRange            `json:"time_range"`
	IntervalMs int64                `json:"interval_ms"`
	Buckets    []histogramBucketDTO `json:"buckets"`
	Total      int64                `json:"total"`
	DurationMs int64                `json:"duration_ms"`
	Warnings   []warningDTO         `json:"warnings,omitempty"`
}

type histogramBucketDTO struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	Count int64     `json:"count"`
}

func (s *Server) handleQueryHistogram(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	req, root, search, ok := readQueryRequest(w, r)
	if !ok {
		return
	}
	if s.executor == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "query executor not configured", nil)
		return
	}
	res, err := s.executor.Histogram(r.Context(), query.Request{
		From:         req.TimeRange.From.UTC(),
		To:           req.TimeRange.To.UTC(),
		Filter:       root,
		Search:       search,
		MaxTimeRange: s.maxTimeRange,
	})
	if err != nil {
		s.writeQueryError(w, err)
		return
	}
	out := histogramResponse{
		TimeRange:  timeRange{From: query.JSONTime(res.From), To: query.JSONTime(res.To)},
		IntervalMs: res.Interval.Milliseconds(),
		Buckets:    make([]histogramBucketDTO, len(res.Buckets)),
		Total:      res.Total,
		DurationMs: res.DurationMs,
		Warnings:   s.segmentWarnings(res.Unavailable, res.WrongColumns, res.TooLarge),
	}
	for i, b := range res.Buckets {
		out.Buckets[i] = histogramBucketDTO{Start: query.JSONTime(b.Start), End: query.JSONTime(b.End), Count: b.Count}
	}
	writeJSON(w, http.StatusOK, out)
}
