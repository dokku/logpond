package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/segments"
)

// segmentReopeningRetryAfter is the Retry-After of a 503
// segment_reopening, in seconds (#233).
const segmentReopeningRetryAfter = "5"

// sealedReadsBusyRetryAfter is the Retry-After of a 503
// sealed_reads_busy, in seconds (#173).
const sealedReadsBusyRetryAfter = "1"

// timestampCheckRetryAfter is the Retry-After of a 503
// timestamp_check_busy, in seconds (#406).
const timestampCheckRetryAfter = "1"

// queryRequest is the wire shape of POST /api/query (§13.4). The
// handler accepts Form A (`q`), Form B (`filter`), and Form C
// (`filters`); only one may be set.
type queryRequest struct {
	TimeRange *timeRange        `json:"time_range"`
	Q         string            `json:"q,omitempty"`
	Filter    json.RawMessage   `json:"filter,omitempty"`
	Filters   []json.RawMessage `json:"filters,omitempty"`
	Search    string            `json:"search,omitempty"`
	Facets    []string          `json:"facets,omitempty"`
	Sort      []query.SortKey   `json:"sort,omitempty"`
	Limit     int               `json:"limit,omitempty"`
	Cursor    string            `json:"cursor,omitempty"`
	// BodyLimit is the bytes of message, raw and each attribute string
	// returned per event (#142): absent is query.result_body_limit, 0
	// returns them whole.
	BodyLimit *int64 `json:"body_limit,omitempty"`
}

type timeRange struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

type queryResponse struct {
	Events     []eventDTO          `json:"events"`
	NextCursor string              `json:"next_cursor,omitempty"`
	Stats      statsDTO            `json:"stats"`
	Facets     map[string]facetDTO `json:"facets"`
	Warnings   []warningDTO        `json:"warnings,omitempty"`
}

// warningDTO is a warning beside results that are otherwise complete:
// segment_unavailable lists the open segments a query skipped because
// they cannot be read while the disk is full (#144); segment_too_large
// the sealed segments it skipped because reading them needs more than
// memory_limits.sealed_reads (#173); facet_unavailable the facets that
// could not be computed (#173).
type warningDTO struct {
	Code     string   `json:"code"`
	Message  string   `json:"message"`
	Segments []string `json:"segments,omitempty"`
	Facets   []string `json:"facets,omitempty"`
}

// unavailableWarnings is the warnings list for the skipped segments ids.
func unavailableWarnings(ids []string) []warningDTO {
	if len(ids) == 0 {
		return nil
	}
	return []warningDTO{{
		Code:     "segment_unavailable",
		Message:  "some open segments cannot be read while the disk is full; their events are missing from these results until space frees",
		Segments: ids,
	}}
}

// segmentWarnings is unavailableWarnings, with a warning of its own for
// the segments among ids in wrong, whose columns searches cannot read
// (#411), plus a segment_too_large warning for the segments skipped as
// too large.
func (s *Server) segmentWarnings(ids []string, wrong map[string]string, tooLarge []query.TooLargeSegment) []warningDTO {
	out := unavailableWarnings(query.ReadableLater(ids, wrong))
	if len(wrong) > 0 {
		segs := slices.Sorted(maps.Keys(wrong))
		out = append(out, warningDTO{
			Code:     "segment_unavailable",
			Message:  query.WrongColumnsMessage(wrong) + ". The events are missing from these results: copy the segment's Parquet out of rehydrated/, import a corrected file under another segment_id, and only then evict the segment",
			Segments: segs,
		})
	}
	if len(tooLarge) == 0 {
		return out
	}
	segs := make([]string, len(tooLarge))
	for i, t := range tooLarge {
		segs[i] = t.ID
	}
	var limit int64
	if s.executor != nil {
		limit = s.executor.SealedReadLimit()
	}
	return append(out, warningDTO{
		Code:     "segment_too_large",
		Message:  query.TooLargeMessage(tooLarge, limit) + "; their events are missing from these results",
		Segments: segs,
	})
}

// facetWarnings is a facet_unavailable warning naming the facets that
// could not be computed.
func facetWarnings(facets map[string]query.FacetResult) []warningDTO {
	var names []string
	for name, fr := range facets {
		if fr.Unavailable != "" {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	return []warningDTO{{
		Code:    "facet_unavailable",
		Message: "some facets could not be computed; the results and the other facets are complete",
		Facets:  names,
	}}
}

type facetDTO struct {
	Values         []facetValueDTO `json:"values"`
	CardinalityCap int             `json:"cardinality_cap"`
	Truncated      bool            `json:"truncated"`
	TruncatedCount int             `json:"truncated_count,omitempty"`
	SampleSegments int             `json:"sample_segments"`
	// Approximate and DistinctEstimate are set for a facet computed from
	// each segment's top values (#173); DistinctEstimate is a lower
	// bound, "at least about".
	Approximate      bool  `json:"approximate,omitempty"`
	DistinctEstimate int64 `json:"distinct_estimate,omitempty"`
	// Unavailable is set, with no values, for a facet that could not be
	// computed (#173).
	Unavailable *facetUnavailableDTO `json:"unavailable,omitempty"`
}

type facetUnavailableDTO struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// FacetInvalidFieldText is the text of a facet whose field can't be
// searched (#224).
const FacetInvalidFieldText = "This facet's field can't be searched, so it isn't counted."

// FacetUnavailableMessage is the text of a facet that could not be
// computed, by its code (the UI shows the same).
func FacetUnavailableMessage(code string) string {
	switch code {
	case query.FacetNotSupported:
		return "Message and raw can't be used as facets."
	case query.FacetOutOfMemory:
		return "Too many values to count in memory. Narrow the search or the time range."
	case query.FacetInvalidField:
		return FacetInvalidFieldText
	}
	return ""
}

type facetValueDTO struct {
	Value string `json:"value"`
	Count int64  `json:"count"`
}

type eventDTO struct {
	Timestamp  string         `json:"timestamp"`
	Service    *string        `json:"service"`
	Level      *string        `json:"level"`
	Message    *string        `json:"message"`
	Host       *string        `json:"host"`
	Source     string         `json:"source"`
	Attributes map[string]any `json:"attributes"`
	Raw        string         `json:"raw"`
	// ID names the event for GET /api/events/{id}; Truncated is set
	// when a body limit cut something (#142).
	ID        string        `json:"id,omitempty"`
	Truncated *truncatedDTO `json:"truncated,omitempty"`
}

// truncatedDTO gives the full byte length of each body a limit cut:
// message, raw, and each attribute string by its path.
type truncatedDTO struct {
	Message    int64            `json:"message,omitempty"`
	Raw        int64            `json:"raw,omitempty"`
	Attributes map[string]int64 `json:"attributes,omitempty"`
}

type statsDTO struct {
	RowsScanned  int64 `json:"rows_scanned"`
	RowsReturned int64 `json:"rows_returned"`
	SegmentsRead int   `json:"segments_read"`
	DurationMs   int64 `json:"duration_ms"`
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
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

	forms := 0
	if req.Q != "" {
		forms++
	}
	if len(req.Filter) > 0 {
		forms++
	}
	if len(req.Filters) > 0 {
		forms++
	}
	if forms > 1 {
		writeError(w, http.StatusBadRequest, "bad_request", "q, filter, and filters are mutually exclusive", nil)
		return
	}

	var root query.Node
	search := req.Search
	if req.Q != "" {
		pres, err := parser.Parse(req.Q)
		if err != nil {
			var pe parser.ParseError
			if errors.As(err, &pe) {
				writeError(w, http.StatusBadRequest, "invalid_query_syntax", pe.Msg, map[string]any{"column": pe.Col})
				return
			}
			writeError(w, http.StatusBadRequest, "invalid_query_syntax", err.Error(), nil)
			return
		}
		if pres.Filter != nil {
			root = pres.Filter
		}
		search = query.JoinSearch(search, pres.Search)
	} else if len(req.Filter) > 0 {
		n, err := query.UnmarshalNode(req.Filter)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_filter", err.Error(), nil)
			return
		}
		root = n
	} else if len(req.Filters) > 0 {
		nodes := make([]query.Node, 0, len(req.Filters))
		for i, raw := range req.Filters {
			n, err := query.UnmarshalNode(raw)
			if err != nil {
				writeError(w, http.StatusBadRequest, "invalid_filter", fmt.Sprintf("filters[%d]: %s", i, err), nil)
				return
			}
			nodes = append(nodes, n)
		}
		root = query.Group{Op: query.OpAnd, Children: nodes}
	}
	if !checkSearches(w, search, root) {
		return
	}

	if s.executor == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "query executor not configured", nil)
		return
	}

	bodyLimit := s.resultBodyLimit()
	if req.BodyLimit != nil {
		bodyLimit = *req.BodyLimit
		if bodyLimit < 0 || (bodyLimit > 0 && bodyLimit < query.MinDisplayLimit) {
			writeError(w, http.StatusBadRequest, "bad_request",
				fmt.Sprintf("body_limit must be 0 or at least %d", query.MinDisplayLimit), nil)
			return
		}
	}
	form := query.FormAPI
	if bodyLimit == 0 {
		form = query.FormFull
	}

	specs, unknown := s.resolveFacetSpecs(req.Facets)
	if len(unknown) > 0 {
		writeError(w, http.StatusBadRequest, "bad_request",
			fmt.Sprintf("unknown facets: %v", unknown), map[string]any{"unknown": unknown})
		return
	}

	queryStart := time.Now()
	resp, err := s.executor.Run(r.Context(), query.Request{
		From:             req.TimeRange.From.UTC(),
		To:               req.TimeRange.To.UTC(),
		Filter:           root,
		Search:           search,
		Sort:             req.Sort,
		Limit:            req.Limit,
		Cursor:           req.Cursor,
		MaxTimeRange:     s.maxTimeRange,
		MaxTermSortRange: s.maxTermSort,
		Facets:           specs,
		FacetSampleSize:  s.facetSampleSize,
		Form:             form,
		DisplayLimit:     bodyLimit,
	})
	if s.metrics != nil {
		s.metrics.QueryDuration.Observe(time.Since(queryStart).Seconds())
		if len(specs) > 0 && resp.Stats.FacetDurationMs > 0 {
			s.metrics.FacetComputeDuration.Observe(float64(resp.Stats.FacetDurationMs) / 1000.0)
		}
	}
	if err != nil {
		s.writeQueryError(w, err)
		return
	}

	out := queryResponse{
		Events:     make([]eventDTO, 0, len(resp.Events)),
		NextCursor: resp.NextCursor,
		Stats: statsDTO{
			RowsScanned:  resp.Stats.RowsScanned,
			RowsReturned: resp.Stats.RowsReturned,
			SegmentsRead: resp.Stats.SegmentsRead,
			DurationMs:   resp.Stats.DurationMs,
		},
		Facets:   map[string]facetDTO{},
		Warnings: append(s.segmentWarnings(resp.Unavailable, resp.WrongColumns, resp.TooLarge), facetWarnings(resp.Facets)...),
	}
	for _, ev := range resp.Events {
		out.Events = append(out.Events, toEventDTO(ev, bodyLimit))
	}
	for name, fr := range resp.Facets {
		out.Facets[name] = toFacetDTO(fr)
	}
	writeJSON(w, http.StatusOK, out)
}

// resolveFacetSpecs maps facet names into executor-ready specs using
// the registry. An empty `requested` list expands to "all facets"
// (§13.4: the response includes all configured facets when the request
// omits `facets`). Unknown names are returned for a 400 reply.
func (s *Server) resolveFacetSpecs(requested []string) ([]query.FacetSpec, []string) {
	if s.facets == nil {
		return nil, nil
	}
	if len(requested) == 0 {
		all := s.facets.List()
		out := make([]query.FacetSpec, 0, len(all))
		for _, d := range all {
			out = append(out, query.FacetSpec{
				Name: d.Name, Field: d.Field, CardinalityCap: d.CardinalityCap,
			})
		}
		return out, nil
	}
	out := make([]query.FacetSpec, 0, len(requested))
	var unknown []string
	for _, name := range requested {
		d, ok := s.facets.Get(name)
		if !ok {
			unknown = append(unknown, name)
			continue
		}
		out = append(out, query.FacetSpec{
			Name: d.Name, Field: d.Field, CardinalityCap: d.CardinalityCap,
		})
	}
	return out, unknown
}

func toFacetDTO(fr query.FacetResult) facetDTO {
	values := make([]facetValueDTO, 0, len(fr.Values))
	for _, v := range fr.Values {
		values = append(values, facetValueDTO{Value: v.Value, Count: v.Count})
	}
	dto := facetDTO{
		Values:           values,
		CardinalityCap:   fr.CardinalityCap,
		Truncated:        fr.Truncated,
		TruncatedCount:   fr.TruncatedCount,
		SampleSegments:   fr.SampleSegments,
		Approximate:      fr.Approximate,
		DistinctEstimate: fr.DistinctEstimate,
	}
	if fr.Approximate {
		dto.TruncatedCount = 0
	}
	if fr.Unavailable != "" {
		dto.Unavailable = &facetUnavailableDTO{Code: fr.Unavailable, Message: FacetUnavailableMessage(fr.Unavailable)}
	}
	return dto
}

// checkSearches refuses a request's raw search or search leaf that holds
// a wildcard word over the limits with 400 invalid_query_syntax (#321).
// The executor runs such a word as literal text, for stored queries.
func checkSearches(w http.ResponseWriter, search string, root query.Node) bool {
	if err := query.ValidateSearches(search, root); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_query_syntax", err.Error(), nil)
		return false
	}
	return true
}

func (s *Server) writeQueryError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, query.ErrInvalidTimeRange):
		writeError(w, http.StatusBadRequest, "invalid_time_range", err.Error(), nil)
	case errors.Is(err, query.ErrTimeRangeTooLarge):
		writeError(w, http.StatusBadRequest, "time_range_too_large", err.Error(), nil)
	case errors.Is(err, query.ErrCursorInvalidated):
		writeError(w, http.StatusGone, "cursor_invalidated", err.Error(), nil)
	case query.IsFilterTooDeep(err):
		writeError(w, http.StatusBadRequest, "filter_too_deep", err.Error(), nil)
	case errors.Is(err, query.ErrInvalidSearch):
		writeError(w, http.StatusBadRequest, "invalid_query_syntax", err.Error(), nil)
	case errors.Is(err, query.ErrInvalidFilter):
		writeError(w, http.StatusBadRequest, "invalid_filter", err.Error(), nil)
	case errors.Is(err, query.ErrInvalidSort):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
	case errors.Is(err, segments.ErrSegmentReopening):
		// The open segment's database was being reopened for the whole
		// of the read's wait (#233).
		w.Header().Set("Retry-After", segmentReopeningRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "segment_reopening", err.Error(), nil)
	case errors.Is(err, query.ErrSealedReadsBusy):
		// The sealed-read pool stayed full for a request's first
		// statement's 30s wait while more than four other requests were queued
		// ahead of it (#173).
		w.Header().Set("Retry-After", sealedReadsBusyRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "sealed_reads_busy",
			"searches are busy; try again in a few seconds", nil)
	case errors.Is(err, query.ErrTimestampCheck):
		// The filter's timestamp values could not be checked within the
		// check's 2s (#406). The executor logged why.
		w.Header().Set("Retry-After", timestampCheckRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "timestamp_check_busy", err.Error(), nil)
	case errors.Is(err, query.ErrSegmentTooLarge):
		// An export's segment is too large for memory_limits.sealed_reads,
		// found before its first byte (#173).
		s.logger.Warn("export refused: segment too large to read", "err", err)
		writeError(w, http.StatusUnprocessableEntity, "segment_too_large", err.Error(), nil)
	case errors.Is(err, query.ErrSealedReadOutOfMemory):
		s.logger.Warn("query ran out of memory", "err", err)
		writeError(w, http.StatusInternalServerError, "query_out_of_memory", err.Error(), nil)
	case errors.Is(err, query.ErrSegmentSealing):
		// An export's open segment is sealing; its rows can be read once
		// the seal ends (#230).
		s.logger.Warn("export refused while a segment seals", "err", err)
		w.Header().Set("Retry-After", segmentReopeningRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "segment_sealing", err.Error(), nil)
	default:
		s.logger.Error("query failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
	}
}

// resultBodyLimit is query.result_body_limit as last applied.
func (s *Server) resultBodyLimit() int64 {
	if cfg := s.config.Load(); cfg != nil {
		return cfg.Query.ResultBodyLimitBytes()
	}
	return config.Query{}.ResultBodyLimitBytes()
}

// toEventDTO shapes an event for the API, cutting each attribute
// string over limit bytes (0 keeps them whole); the executor already
// cut message and raw.
func toEventDTO(ev query.ResultEvent, limit int64) eventDTO {
	dto := eventDTO{
		Timestamp: ev.Timestamp.UTC().Format(time.RFC3339Nano),
		Source:    ev.Source,
		Raw:       ev.Raw,
		ID:        ev.ID,
	}
	if ev.Service.Valid {
		v := ev.Service.String
		dto.Service = &v
	}
	if ev.Level.Valid {
		v := ev.Level.String
		dto.Level = &v
	}
	if ev.Message.Valid {
		v := ev.Message.String
		dto.Message = &v
	}
	if ev.Host.Valid {
		v := ev.Host.String
		dto.Host = &v
	}
	if ev.Attributes != "" {
		var attrs map[string]any
		if err := json.Unmarshal([]byte(ev.Attributes), &attrs); err == nil {
			dto.Attributes = attrs
		}
	}
	if dto.Attributes == nil {
		dto.Attributes = map[string]any{}
	}
	cut := query.CutAttributes(dto.Attributes, limit)
	if ev.Cut.Any() || cut != nil {
		dto.Truncated = &truncatedDTO{Message: ev.Cut.Message, Raw: ev.Cut.Raw, Attributes: cut}
	}
	return dto
}
