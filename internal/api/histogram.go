package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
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
	var req queryRequest
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
		return
	}
	if req.TimeRange == nil || req.TimeRange.From.IsZero() || req.TimeRange.To.IsZero() {
		writeError(w, http.StatusBadRequest, "invalid_time_range", "time_range.from and time_range.to are required", nil)
		return
	}
	root, search, ok := histogramFilter(w, req)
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
		TimeRange:  timeRange{From: res.From, To: res.To},
		IntervalMs: res.Interval.Milliseconds(),
		Buckets:    make([]histogramBucketDTO, len(res.Buckets)),
		Total:      res.Total,
		DurationMs: res.DurationMs,
		Warnings:   s.segmentWarnings(res.Unavailable, res.TooLarge),
	}
	for i, b := range res.Buckets {
		out.Buckets[i] = histogramBucketDTO{Start: b.Start, End: b.End, Count: b.Count}
	}
	writeJSON(w, http.StatusOK, out)
}

// histogramFilter resolves Form A, B or C of a query request into the
// filter tree and free-text search, the way /api/query and
// /api/query/count do. It writes the error envelope and returns false
// when the request is invalid.
func histogramFilter(w http.ResponseWriter, req queryRequest) (query.Node, string, bool) {
	forms := 0
	for _, set := range []bool{req.Q != "", len(req.Filter) > 0, len(req.Filters) > 0} {
		if set {
			forms++
		}
	}
	if forms > 1 {
		writeError(w, http.StatusBadRequest, "bad_request", "q, filter, and filters are mutually exclusive", nil)
		return nil, "", false
	}
	search := req.Search
	switch {
	case req.Q != "":
		pres, err := parser.Parse(req.Q)
		if err != nil {
			var pe parser.ParseError
			if errors.As(err, &pe) {
				writeError(w, http.StatusBadRequest, "invalid_query_syntax", pe.Msg, map[string]any{"column": pe.Col})
			} else {
				writeError(w, http.StatusBadRequest, "invalid_query_syntax", err.Error(), nil)
			}
			return nil, "", false
		}
		if pres.Search != "" {
			if search != "" {
				search += " "
			}
			search += pres.Search
		}
		return pres.Filter, search, true
	case len(req.Filter) > 0:
		n, err := query.UnmarshalNode(req.Filter)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_filter", err.Error(), nil)
			return nil, "", false
		}
		return n, search, true
	case len(req.Filters) > 0:
		nodes := make([]query.Node, 0, len(req.Filters))
		for i, raw := range req.Filters {
			n, err := query.UnmarshalNode(raw)
			if err != nil {
				writeError(w, http.StatusBadRequest, "invalid_filter", fmt.Sprintf("filters[%d]: %s", i, err), nil)
				return nil, "", false
			}
			nodes = append(nodes, n)
		}
		return query.Group{Op: query.OpAnd, Children: nodes}, search, true
	}
	return nil, search, true
}
