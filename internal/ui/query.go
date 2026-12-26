package ui

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/dokku/logpond/internal/segments"
)

// queryFormInput is the wire shape of the HTMX-submitted search form.
// HTMX serializes the form as application/x-www-form-urlencoded so we
// pull fields off r.PostForm rather than decoding JSON.
type queryFormInput struct {
	Q           string
	TimePreset  string
	From        string
	To          string
	Sort        string
	Limit       int
	Cursor      string
	FacetClicks []facetSelection // composed from data attributes by Alpine
}

type facetSelection struct {
	Field  string
	Values []string
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	if !s.parseQueryForm(w, r) {
		return
	}
	in := readQueryForm(r)
	req, err := s.buildQueryRequest(in, 50)
	if err != nil {
		s.renderError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	// The rows show the start of message; the rest loads on open (#142).
	req.Form, req.DisplayLimit = query.FormUI, rowMessageBytes
	resp, err := s.executor.Run(r.Context(), req)
	if err != nil {
		s.renderQueryError(w, err)
		return
	}
	view := s.buildResultsViewQ(r, resp, req, in.Q)
	view.Export = newExportSearch(req, in.Q)
	view.Rehydrate = s.rehydrateBanner(r.Context(), req.From, req.To)
	setSearchHistoryHeader(w, r, in)
	s.renderHTML(w, "fragments/result_list.html", view, http.StatusOK)
}

// parseQueryForm reads a search form of at most query.MaxBody bytes,
// the API's limit on a query (#416), or renders the error.
func (s *Server) parseQueryForm(w http.ResponseWriter, r *http.Request) bool {
	r.Body = http.MaxBytesReader(w, r.Body, query.MaxBody)
	err := r.ParseForm()
	var mbe *http.MaxBytesError
	switch {
	case err == nil:
		return true
	case errors.As(err, &mbe):
		s.renderError(w, http.StatusRequestEntityTooLarge, "payload_too_large", query.BodyTooLarge(r.ContentLength))
	default:
		s.renderError(w, http.StatusBadRequest, "bad_request", err.Error())
	}
	return false
}

func (s *Server) handleLoadMore(w http.ResponseWriter, r *http.Request) {
	// The button appends to the result list; an error answer replaces
	// the button instead, so it never lands inside the list. A success
	// clears the headers below (#276).
	w.Header().Set("HX-Retarget", "this")
	w.Header().Set("HX-Reswap", "outerHTML")
	cursor := r.URL.Query().Get("cursor")
	reqB64 := r.URL.Query().Get("request")
	if cursor == "" || reqB64 == "" {
		s.renderError(w, http.StatusBadRequest, "bad_request", "missing cursor or request")
		return
	}
	raw, err := base64.URLEncoding.DecodeString(reqB64)
	if err != nil {
		s.renderError(w, http.StatusBadRequest, "bad_request", "invalid request token")
		return
	}
	var saved savedRequest
	if err := json.Unmarshal(raw, &saved); err != nil {
		s.renderError(w, http.StatusBadRequest, "bad_request", "corrupt request token")
		return
	}
	req := saved.toRequest()
	req.Cursor = cursor
	// The token comes from the client: keep it to what the Search view
	// sends, a sort on timestamp alone within query.max_time_range
	// (#245 review).
	req.Sort = searchSortKeys(timestampOrder(saved.Sort))
	req.MaxTimeRange = time.Duration(s.maxTimeRange) * time.Second
	req.MaxTermSortRange = s.maxTermSort
	req.Form, req.DisplayLimit = query.FormUI, rowMessageBytes
	resp, err := s.executor.Run(r.Context(), req)
	if err != nil {
		s.renderQueryError(w, err)
		return
	}
	view := s.buildResultsViewQ(r, resp, req, saved.Q)
	// Load more appends to the result list, so emit only the rows plus
	// out-of-band swaps of the Load more control and the status line
	// (#276).
	w.Header().Del("HX-Retarget")
	w.Header().Del("HX-Reswap")
	s.renderHTML(w, "fragments/load_more.html", view, http.StatusOK)
}

// buildResultsView packages the executor output for the result_list
// fragment, including the base64-encoded request that load-more sends
// back to continue pagination.
func (s *Server) buildResultsViewQ(r *http.Request, resp query.Response, req query.Request, q string) resultsView {
	view := s.buildResultsView(resp, req)
	view.IsAdmin = s.isAdmin(r)
	if s.promotions != nil {
		markFacetMenus(view.Sidebar, s.promotions.Known, view.IsAdmin)
	}
	if view.NextCursor != "" {
		saved := savedFromRequest(req)
		saved.Q = q
		raw, _ := json.Marshal(saved)
		view.RequestB64 = base64.URLEncoding.EncodeToString(raw)
	}
	return view
}

func (s *Server) buildResultsView(resp query.Response, req query.Request) resultsView {
	events := make([]eventView, 0, len(resp.Events))
	for _, ev := range resp.Events {
		events = append(events, toEventView(ev))
	}
	var defs []facets.Definition
	if s.facets != nil {
		defs = s.facets.List()
	}
	sidebar := toFacetViews(defs, resp.Facets)
	out := resultsView{
		Events:      events,
		NextCursor:  resp.NextCursor,
		Stats:       resp.Stats,
		Sidebar:     sidebar,
		Unavailable: query.ReadableLater(resp.Unavailable, resp.WrongColumns),
		Wrong:       s.executor.WrongColumnsNotice(context.Background(), resp.WrongColumns),
		TooLarge:    tooLargeIDs(resp.TooLarge),
	}
	out.NeedsMemory, out.Unavailable = s.executor.SplitNeedsMemory(out.Unavailable)
	out.NeedsMemoryAdvice = s.executor.NeedsMemoryAdvice(out.NeedsMemory)
	if resp.NextCursor != "" {
		saved := savedFromRequest(req)
		raw, _ := json.Marshal(saved)
		out.RequestB64 = base64.URLEncoding.EncodeToString(raw)
	}
	return out
}

// savedRequest is the persistable form of query.Request the load-more
// link round-trips. It carries enough to rebuild the request on the
// next click; not all fields need to survive (facets, for instance,
// are recomputed each page).
type savedRequest struct {
	From   time.Time       `json:"from"`
	To     time.Time       `json:"to"`
	Q      string          `json:"q,omitempty"`
	Search string          `json:"search,omitempty"`
	Sort   []query.SortKey `json:"sort,omitempty"`
	Limit  int             `json:"limit,omitempty"`
}

func savedFromRequest(r query.Request) savedRequest {
	out := savedRequest{From: query.JSONTime(r.From), To: query.JSONTime(r.To), Search: r.Search, Sort: r.Sort, Limit: r.Limit}
	// We don't preserve the filter tree directly; we re-parse from `q`
	// on each load-more. The handler reconstructs Q from req.Search for
	// load-more requests issued from a tree-only filter; that branch is
	// not user-reachable in v1 since the UI submits via Q only.
	return out
}

func (sr savedRequest) toRequest() query.Request {
	out := query.Request{
		From:   sr.From,
		To:     sr.To,
		Search: sr.Search,
		Sort:   sr.Sort,
		Limit:  sr.Limit,
	}
	// The query is the search's own text: its parse gives both the
	// filter and the term, so Search (saved from the same parse) is
	// replaced, not added to (#298).
	if sr.Q != "" {
		pres, err := parser.Parse(sr.Q)
		if err == nil {
			out.Filter = pres.Filter
			out.Search = pres.Search
		}
	}
	return out
}

func readQueryForm(r *http.Request) queryFormInput {
	in := queryFormInput{
		Q:          strings.TrimSpace(r.PostFormValue("q")),
		TimePreset: r.PostFormValue("time_preset"),
		From:       r.PostFormValue("from"),
		To:         r.PostFormValue("to"),
		Sort:       r.PostFormValue("sort"),
		Cursor:     r.PostFormValue("cursor"),
	}
	if v, err := strconv.Atoi(r.PostFormValue("limit")); err == nil {
		in.Limit = v
	}
	return in
}

// buildQueryRequest converts the form values into a query.Request,
// resolving the time-range preset to absolute bounds and parsing `q`
// into a filter tree. defaultLimit applies when limit isn't set.
func (s *Server) buildQueryRequest(in queryFormInput, defaultLimit int) (query.Request, error) {
	from, to, err := resolveTimeRange(in.TimePreset, in.From, in.To)
	if err != nil {
		return query.Request{}, err
	}
	limit := in.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	req := query.Request{
		From:             from,
		To:               to,
		Limit:            limit,
		Cursor:           in.Cursor,
		Sort:             searchSortKeys(in.Sort),
		MaxTimeRange:     time.Duration(s.maxTimeRange) * time.Second,
		MaxTermSortRange: s.maxTermSort,
		FacetSampleSize:  s.facetSampleSize,
	}
	if in.Q != "" {
		pres, perr := parser.Parse(in.Q)
		if perr != nil {
			return query.Request{}, fmt.Errorf("query syntax: %w", perr)
		}
		if pres.Filter != nil {
			req.Filter = pres.Filter
		}
		req.Search = pres.Search
	}
	if s.facets != nil {
		for _, d := range s.facets.List() {
			req.Facets = append(req.Facets, query.FacetSpec{
				Name: d.Name, Field: d.Field, CardinalityCap: d.CardinalityCap,
			})
		}
	}
	return req, nil
}

// resolveTimeRange maps the form preset into absolute (from, to). A
// "custom" preset reads From/To as RFC3339 or browser-native
// `datetime-local` strings; anything else is parsed as a fixed window
// ending "now".
func resolveTimeRange(preset, fromS, toS string) (time.Time, time.Time, error) {
	now := time.Now().UTC()
	switch preset {
	case "15m":
		return now.Add(-15 * time.Minute), now, nil
	case "1h", "":
		return now.Add(-time.Hour), now, nil
	case "6h":
		return now.Add(-6 * time.Hour), now, nil
	case "24h":
		return now.Add(-24 * time.Hour), now, nil
	case "7d":
		return now.Add(-7 * 24 * time.Hour), now, nil
	case "custom":
		from, ferr := parseLocalOrRFC3339(fromS)
		if ferr != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid from: %w", ferr)
		}
		to, terr := parseLocalOrRFC3339(toS)
		if terr != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid to: %w", terr)
		}
		return from, to, nil
	}
	return now.Add(-time.Hour), now, nil
}

func parseLocalOrRFC3339(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, errors.New("empty")
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	// HTML datetime-local emits YYYY-MM-DDTHH:MM(:SS) without timezone.
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02T15:04"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognised time format %q", s)
}

func (s *Server) renderQueryError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, query.ErrInvalidTimeRange):
		s.renderError(w, http.StatusBadRequest, "invalid_time_range", err.Error())
	case errors.Is(err, query.ErrTimeRangeTooLarge):
		s.renderError(w, http.StatusBadRequest, "time_range_too_large", err.Error())
	case errors.Is(err, query.ErrCursorInvalidated):
		s.renderError(w, http.StatusGone, "cursor_invalidated", err.Error())
	case errors.Is(err, query.ErrInvalidSort):
		s.renderError(w, http.StatusBadRequest, "bad_request", err.Error())
	case query.IsFilterTooDeep(err):
		s.renderError(w, http.StatusBadRequest, "filter_too_deep", err.Error())
	case errors.Is(err, query.ErrFilterTooLarge):
		s.renderError(w, http.StatusBadRequest, "filter_too_large", err.Error())
	case errors.Is(err, query.ErrInvalidSearch):
		s.renderError(w, http.StatusBadRequest, "invalid_query_syntax", err.Error())
	case errors.Is(err, query.ErrInvalidFilter):
		s.renderError(w, http.StatusBadRequest, "invalid_filter", err.Error())
	case errors.Is(err, segments.ErrSegmentReopening):
		s.renderReopening(w, err)
	case errors.Is(err, query.ErrSealedReadsBusy):
		s.renderBusy(w)
	case errors.Is(err, query.ErrTimestampCheck):
		s.renderTimestampCheckBusy(w)
	case errors.Is(err, query.ErrSealedReadOutOfMemory):
		s.logger.Warn("ui query ran out of memory", "err", err)
		s.renderError(w, http.StatusOK, "query_out_of_memory", err.Error())
	default:
		s.logger.Error("ui query failed", "err", err)
		s.renderError(w, http.StatusInternalServerError, "internal_error", query.PublicMessage(err))
	}
}

// segmentReopeningMessage is what the Search view shows in place of
// results, the count or the histogram when a read waited its limit for
// the open hour's reopen (#233).
const segmentReopeningMessage = "the open hour's database is being reopened; search again in a few seconds"

// renderReopening shows segmentReopeningMessage. It answers 200, since
// htmx swaps only a successful response into the page, with the API's
// Retry-After (#233).
func (s *Server) renderReopening(w http.ResponseWriter, err error) {
	s.logger.Warn("ui query waited for an open segment's reopen", "err", err)
	w.Header().Set("Retry-After", "5")
	s.renderError(w, http.StatusOK, "segment_reopening", segmentReopeningMessage)
}

// sealedReadsBusyMessage is what the Search view shows in place of
// results, the count or the histogram when the sealed-read pool stayed
// full for the request's first statement's 30s wait while more than four
// other requests were queued ahead of it, as with two or more pages at
// once; one
// page alone waits instead (#173). It does not
// retry on its own, so it says so plainly.
const sealedReadsBusyMessage = "Searches are busy. Try again in a few seconds."

// renderBusy shows sealedReadsBusyMessage with a 200, since htmx swaps
// only a successful response, and the API's Retry-After.
func (s *Server) renderBusy(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	s.renderError(w, http.StatusOK, "sealed_reads_busy", sealedReadsBusyMessage)
}

// timestampCheckBusyMessage is what the Search view shows in place of
// results, the count or the histogram when the filter's timestamp values
// could not be checked in time (#406).
const timestampCheckBusyMessage = "The time in this filter could not be checked. Try again in a few seconds."

// renderTimestampCheckBusy shows timestampCheckBusyMessage as renderBusy
// does its own, with a 200 and the API's Retry-After.
func (s *Server) renderTimestampCheckBusy(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	s.renderError(w, http.StatusOK, "timestamp_check_busy", timestampCheckBusyMessage)
}

func (s *Server) renderError(w http.ResponseWriter, status int, code, msg string) {
	body, err := s.tmpl.render("fragments/error.html", map[string]any{"Code": code, "Message": msg})
	if err != nil {
		http.Error(w, msg, status)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// tooLargeIDs is the ids of segments skipped as too large.
func tooLargeIDs(segs []query.TooLargeSegment) []string {
	if len(segs) == 0 {
		return nil
	}
	out := make([]string, len(segs))
	for i, t := range segs {
		out[i] = t.ID
	}
	return out
}
