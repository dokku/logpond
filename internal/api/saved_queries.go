package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

// Saved queries (PRD §13.13-§13.15): a named query object, stored in
// the catalog's saved_queries table.
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/saved-queries", s.handleListSavedQueries)
		r.Post("/api/saved-queries", s.handleCreateSavedQuery)
		r.Delete("/api/saved-queries/{id}", s.handleDeleteSavedQuery)
	})
}

const (
	savedQueryMaxBody = 64 << 10
	savedQueryMaxName = 200
)

type savedQueryRequest struct {
	Name        string          `json:"name"`
	FreezeTimes bool            `json:"freeze_times"`
	Query       json.RawMessage `json:"query"`
	// Alert optionally sets the saved query's alert (§13.29), so the
	// save dialog stores both in one request.
	Alert json.RawMessage `json:"alert,omitempty"`
}

type savedQueryDTO struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Query     json.RawMessage `json:"query,omitempty"`
	CreatedAt string          `json:"created_at"`
	CreatedBy *creatorDTO     `json:"created_by"`
	Alert     *alertDTO       `json:"alert,omitempty"`
}

// savedTimeRange is the time_range of a saved query. Each end is either
// an RFC 3339 timestamp or a relative time: "now" or "now-<duration>",
// where the duration takes Go units plus "d" for days (now-15m, now-24h,
// now-7d).
type savedTimeRange struct {
	From string `json:"from"`
	To   string `json:"to"`
}

func (s *Server) handleListSavedQueries(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	rows, err := s.catalog.ListSavedQueries(r.Context())
	if err != nil {
		s.writeInternalError(w, "listing saved queries", err)
		return
	}
	out := struct {
		SavedQueries []savedQueryDTO `json:"saved_queries"`
	}{SavedQueries: make([]savedQueryDTO, 0, len(rows))}
	ids := make([]string, 0, len(rows))
	for _, q := range rows {
		ids = append(ids, q.CreatedBy)
	}
	creator := s.creators(r.Context(), ids)
	for _, q := range rows {
		out.SavedQueries = append(out.SavedQueries, savedQueryDTO{
			ID:        q.ID,
			Name:      q.Name,
			Query:     json.RawMessage(q.QueryJSON),
			CreatedAt: q.CreatedAt.UTC().Format(time.RFC3339),
			CreatedBy: creator(q.CreatedBy),
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleCreateSavedQuery(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	defer r.Body.Close()
	var req savedQueryRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, savedQueryMaxBody)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
		return
	}
	name := strings.TrimSpace(req.Name)
	audit.Annotate(r.Context(), "saved_query.create", audit.Target{Type: "saved_query", Name: name}, nil)
	if name == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "name is required", map[string]any{"field": "name"})
		return
	}
	if utf8.RuneCountInString(name) > savedQueryMaxName {
		writeError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("name is longer than %d characters", savedQueryMaxName), map[string]any{"field": "name"})
		return
	}
	var q map[string]json.RawMessage
	if len(bytes.TrimSpace(req.Query)) == 0 || json.Unmarshal(req.Query, &q) != nil || q == nil {
		writeError(w, http.StatusBadRequest, "bad_request", "query must be a JSON object", map[string]any{"field": "query"})
		return
	}
	if !checkSavedSearches(w, q) {
		return
	}
	var alertRule *catalog.AlertRule
	if a := bytes.TrimSpace(req.Alert); len(a) > 0 && string(a) != "null" {
		rule, ok := s.parseAlertRule(w, a, "", "alert.")
		if !ok {
			return
		}
		alertRule = &rule
	}
	now := time.Now().UTC()
	tr, field, err := normalizeSavedTimeRange(q["time_range"], req.FreezeTimes, now)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_time_range", err.Error(), map[string]any{"field": field})
		return
	}
	q["time_range"], _ = json.Marshal(tr)
	queryJSON, err := json.Marshal(q)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), map[string]any{"field": "query"})
		return
	}

	row := catalog.SavedQuery{
		ID:        "sq-" + uuid.NewString()[:8],
		Name:      name,
		QueryJSON: string(queryJSON),
		CreatedAt: now.Truncate(time.Second),
		CreatedBy: actorID(r),
	}
	if err := s.catalog.InsertSavedQuery(r.Context(), row); err != nil {
		if errors.Is(err, catalog.ErrSavedQueryNameTaken) {
			writeError(w, http.StatusConflict, "saved_query_conflict",
				fmt.Sprintf("a saved query named %q already exists", name), map[string]any{"field": "name"})
			return
		}
		s.writeInternalError(w, "saving query", err)
		return
	}
	audit.Annotate(r.Context(), "", audit.Target{Type: "saved_query", ID: row.ID, Name: row.Name}, nil)
	audit.SetChange(r.Context(), nil, savedQueryChange(row))
	out := savedQueryDTO{
		ID:        row.ID,
		Name:      row.Name,
		CreatedAt: row.CreatedAt.Format(time.RFC3339),
		CreatedBy: s.creators(r.Context(), []string{row.CreatedBy})(row.CreatedBy),
	}
	if alertRule != nil {
		alertRule.SavedQueryID = row.ID
		alertRule.CreatedBy = row.CreatedBy
		a, err := s.createAlertForNewQuery(r.Context(), *alertRule, now)
		if err != nil {
			s.writeInternalError(w, "saving alert", err)
			return
		}
		a.CreatedBy = out.CreatedBy
		out.Alert = &a
	}
	writeJSON(w, http.StatusCreated, out)
}

// checkSavedSearches refuses a new saved query whose q, raw search or a
// search leaf of its filter holds a wildcard word over the limits, or
// whose filter is over a limit or compares a field with a value of the
// wrong type, as POST /api/query does (#321, #416). The query that runs
// them refuses the rest, as before: a q that doesn't parse, a filter that
// doesn't decode, a text that is no time and q next to a filter.
func checkSavedSearches(w http.ResponseWriter, q map[string]json.RawMessage) bool {
	var search string
	if raw, ok := q["search"]; ok {
		_ = json.Unmarshal(raw, &search)
	}
	var nodes []query.Node
	tooDeep := func(err error) bool {
		if !query.IsFilterTooDeep(err) {
			return false
		}
		writeFilterError(w, err, map[string]any{"field": "query"})
		return true
	}
	if raw, ok := q["filter"]; ok {
		if n, err := query.UnmarshalNode(raw); err == nil {
			nodes = append(nodes, n)
		} else if tooDeep(err) {
			return false
		}
	}
	if raw, ok := q["filters"]; ok {
		var list []json.RawMessage
		if json.Unmarshal(raw, &list) == nil {
			for _, r := range list {
				if n, err := query.UnmarshalNode(r); err == nil {
					nodes = append(nodes, n)
				} else if tooDeep(err) {
					return false
				}
			}
		}
	}
	// q is not parsed on save, as before #321, so other syntax errors
	// still save; only its free-text words get the wildcard check.
	if raw, ok := q["q"]; ok {
		var text string
		if json.Unmarshal(raw, &text) == nil {
			if res, err := parser.ParseStored(text); err == nil {
				search = query.JoinSearch(search, res.Search)
				if res.Filter != nil {
					nodes = append(nodes, res.Filter)
				}
			}
		}
	}
	var root query.Node
	switch len(nodes) {
	case 0:
	case 1:
		root = nodes[0]
	default:
		root = query.Group{Op: query.OpAnd, Children: nodes}
	}
	if err := query.ValidateSearches(search, root); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_query_syntax", err.Error(), map[string]any{"field": "query"})
		return false
	}
	// #416.
	if err := query.CheckNewFilter(root, search); err != nil {
		writeFilterError(w, err, map[string]any{"field": "query"})
		return false
	}
	return true
}

func (s *Server) handleDeleteSavedQuery(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	id := chi.URLParam(r, "id")
	before, beforeErr := s.catalog.GetSavedQuery(r.Context(), id)
	audit.Annotate(r.Context(), "saved_query.delete", audit.Target{Type: "saved_query", ID: id, Name: before.Name}, nil)
	ok, err := s.catalog.DeleteSavedQuery(r.Context(), id)
	if err != nil {
		s.writeInternalError(w, "deleting saved query", err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("saved query %q not found", id), nil)
		return
	}
	if beforeErr == nil {
		audit.SetChange(r.Context(), savedQueryChange(before), nil)
	}
	w.WriteHeader(http.StatusNoContent)
}

// savedQueryChange is a saved query's audit before/after shape: name,
// query text and time range.
func savedQueryChange(q catalog.SavedQuery) map[string]any {
	var body struct {
		Q         string          `json:"q"`
		TimeRange json.RawMessage `json:"time_range"`
	}
	_ = json.Unmarshal([]byte(q.QueryJSON), &body)
	out := map[string]any{"id": q.ID, "name": q.Name, "q": body.Q}
	var tr any
	if json.Unmarshal(body.TimeRange, &tr) == nil && tr != nil {
		out["time_range"] = tr
	}
	return out
}

// normalizeSavedTimeRange validates a saved query's time_range and
// returns the range to store. With freeze, relative ends are resolved
// against now and stored as absolute RFC 3339 times; without it, they
// are stored as given. The second result names the offending field on
// error.
func normalizeSavedTimeRange(raw json.RawMessage, freeze bool, now time.Time) (savedTimeRange, string, error) {
	var tr savedTimeRange
	if len(raw) == 0 || string(raw) == "null" {
		return tr, "query.time_range", errors.New("query.time_range is required")
	}
	if err := json.Unmarshal(raw, &tr); err != nil {
		return tr, "query.time_range", fmt.Errorf("query.time_range: %w", err)
	}
	tr.From, tr.To = strings.TrimSpace(tr.From), strings.TrimSpace(tr.To)
	from, err := parseSavedTime(tr.From, now)
	if err != nil {
		return tr, "query.time_range.from", fmt.Errorf("query.time_range.from: %w", err)
	}
	to, err := parseSavedTime(tr.To, now)
	if err != nil {
		return tr, "query.time_range.to", fmt.Errorf("query.time_range.to: %w", err)
	}
	if !from.Before(to) {
		return tr, "query.time_range", errors.New("query.time_range.from must be before to")
	}
	if freeze {
		tr.From = frozenTime(from)
		tr.To = frozenTime(to)
	}
	return tr, "", nil
}

// frozenTime is t in RFC 3339, in UTC unless that leaves the years 0 to
// 9999, which the format holds: then t keeps the offset it was sent with,
// so that it can be read again (#435).
func frozenTime(t time.Time) string {
	if u := t.UTC(); u.Year() >= 0 && u.Year() <= 9999 {
		t = u
	}
	return t.Format(time.RFC3339)
}

// parseSavedTime resolves one end of a saved time range: "now",
// "now-<duration>" or an RFC 3339 timestamp.
func parseSavedTime(s string, now time.Time) (time.Time, error) {
	if s == "" {
		return time.Time{}, errors.New("is required")
	}
	if s == "now" {
		return now, nil
	}
	if rest, ok := strings.CutPrefix(s, "now-"); ok {
		d, err := config.ParseDuration(rest)
		if err != nil || d <= 0 {
			return time.Time{}, fmt.Errorf("invalid relative time %q (want now-<duration>, such as now-24h)", s)
		}
		return now.Add(-d), nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid time %q (want RFC 3339, now or now-<duration>)", s)
	}
	return t, nil
}
