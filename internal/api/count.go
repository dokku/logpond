package api

import (
	"net/http"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// countLimitGuard is the soft cap above which /api/query/count
// short-circuits with exact=false (PRD §13.5: counts > 10,000 return a
// lower-bound indicator).
const countLimitGuard = 10001

type countResponse struct {
	Count      int64        `json:"count"`
	Exact      bool         `json:"exact"`
	LowerBound bool         `json:"lower_bound,omitempty"`
	DurationMs int64        `json:"duration_ms"`
	Warnings   []warningDTO `json:"warnings,omitempty"`
}

func (s *Server) handleQueryCount(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	req, root, search, ok := readQueryRequest(w, r)
	if !ok {
		return
	}

	if s.executor == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "query executor not configured", nil)
		return
	}

	countStart := time.Now()
	ctx, unavailable := query.WithUnavailable(r.Context())
	count, exact, _, durationMs, err := s.executor.Count(ctx, query.Request{
		From:         req.TimeRange.From.UTC(),
		To:           req.TimeRange.To.UTC(),
		Filter:       root,
		Search:       search,
		MaxTimeRange: s.maxTimeRange,
	}, countLimitGuard)
	if s.metrics != nil {
		s.metrics.QueryCountDuration.Observe(time.Since(countStart).Seconds())
	}
	if err != nil {
		s.writeQueryError(w, err)
		return
	}
	out := countResponse{
		Count:      count,
		Exact:      exact,
		DurationMs: durationMs,
		Warnings:   s.segmentWarnings(unavailable.IDs(), unavailable.WrongColumns(), unavailable.TooLarge()),
	}
	if !exact {
		out.Count = countLimitGuard - 1
		out.LowerBound = true
	}
	writeJSON(w, http.StatusOK, out)
}
