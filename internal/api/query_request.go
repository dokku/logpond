package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/uploadbody"
)

// queryDrainMax is the most of a body over query.MaxBody that is read and
// discarded so its sender sees the answer (#287).
const queryDrainMax = 32 << 20

// decodeQueryBody reads the JSON body of a query route into v, or writes
// the error: 413 payload_too_large over query.MaxBody.
func decodeQueryBody(w http.ResponseWriter, r *http.Request, v any, useNumber bool) bool {
	if r.ContentLength > query.MaxBody {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", query.BodyTooLarge(r.ContentLength), nil)
		uploadbody.DrainUnread(w, r, uploadbody.Options{Max: queryDrainMax})
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, query.MaxBody))
	if useNumber {
		dec.UseNumber()
	}
	err := dec.Decode(v)
	var mbe *http.MaxBytesError
	var te *json.UnmarshalTypeError
	switch {
	case err == nil:
		return true
	case errors.As(err, &te):
		// encoding/json's own text names Go types.
		what := "the request body"
		if te.Field != "" {
			what = strconv.Quote(te.Field)
		}
		writeError(w, http.StatusBadRequest, "bad_request", what+" has the wrong JSON type", nil)
	case errors.As(err, &mbe):
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", query.BodyTooLarge(-1), nil)
	default:
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
	}
	return false
}

// readQueryRequest reads the body of /api/query, /api/query/count and
// /api/query/histogram and resolves its Form A, B or C into the filter
// tree and the free-text search. It writes the error envelope and returns
// false when the request is invalid.
func readQueryRequest(w http.ResponseWriter, r *http.Request) (req queryRequest, root query.Node, search string, ok bool) {
	if !decodeQueryBody(w, r, &req, true) {
		return req, nil, "", false
	}
	if req.TimeRange == nil || req.TimeRange.From.IsZero() || req.TimeRange.To.IsZero() {
		writeError(w, http.StatusBadRequest, "invalid_time_range", "time_range.from and time_range.to are required", nil)
		return req, nil, "", false
	}
	root, search, ok = requestFilter(w, req)
	return req, root, search, ok && checkSearches(w, search, root)
}

// requestFilter is req's filter tree and free-text search.
func requestFilter(w http.ResponseWriter, req queryRequest) (query.Node, string, bool) {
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
		return pres.Filter, query.JoinSearch(search, pres.Search), true
	case len(req.Filter) > 0:
		n, err := query.UnmarshalNode(req.Filter)
		if err != nil {
			writeFilterError(w, err, nil)
			return nil, "", false
		}
		return n, search, true
	case len(req.Filters) > 0:
		nodes := make([]query.Node, 0, len(req.Filters))
		for i, raw := range req.Filters {
			n, err := query.UnmarshalNode(raw)
			if err != nil {
				writeFilterError(w, fmt.Errorf("filters[%d]: %w", i, err), nil)
				return nil, "", false
			}
			nodes = append(nodes, n)
		}
		return query.Group{Op: query.OpAnd, Children: nodes}, search, true
	}
	return nil, search, true
}

// writeFilterError answers a filter refused before the executor has it:
// filter_too_deep, filter_too_large, or else invalid_filter.
func writeFilterError(w http.ResponseWriter, err error, details map[string]any) {
	code := "invalid_filter"
	switch {
	case query.IsFilterTooDeep(err):
		code = "filter_too_deep"
	case errors.Is(err, query.ErrFilterTooLarge):
		code = "filter_too_large"
	case errors.Is(err, query.ErrInvalidSearch):
		code = "invalid_query_syntax"
	}
	writeError(w, http.StatusBadRequest, code, err.Error(), details)
}
