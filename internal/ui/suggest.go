package ui

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
)

func (s *Server) handleSuggest(w http.ResponseWriter, r *http.Request) {
	if !s.parseQueryForm(w, r) {
		return
	}
	q := r.FormValue("q")
	cursorPos := len(q)
	if v, err := strconv.Atoi(r.FormValue("cursor_pos")); err == nil && v >= 0 && v <= len(q) {
		cursorPos = v
	}

	ctxQ := classifySuggestContext(q, cursorPos)
	max := 20

	var items []suggestionView
	switch ctxQ.kind {
	case sctxField:
		items = s.fieldSuggestions(ctxQ.partial, max)
	case sctxCombinator:
		items = combinatorSuggestions(ctxQ.partial, max)
	case sctxValue:
		items = s.valueSuggestions(r.Context(), ctxQ.field, ctxQ.partial, max)
	}

	view := suggestionsView{Items: items}
	s.renderHTML(w, "fragments/suggestion_list.html", view, http.StatusOK)
}

// suggestContextKind classifies the cursor position for autocomplete. A
// trimmed-down peer of the api package's classifier (kept separate so
// the UI can evolve its surface without rippling into the JSON API).
type suggestContextKind int

const (
	sctxField suggestContextKind = iota
	sctxValue
	sctxCombinator
)

type suggestContext struct {
	kind    suggestContextKind
	field   string
	partial string
}

func classifySuggestContext(q string, pos int) suggestContext {
	if pos > len(q) {
		pos = len(q)
	}
	prefix := q[:pos]
	i := parser.SuggestTokenStart(prefix, len(prefix)) - 1
	partial := prefix[i+1:]
	var prev byte
	if i >= 0 {
		prev = prefix[i]
	}
	switch prev {
	case ':':
		// An `@` path, quoted segments included (#224).
		if f, ok := parser.AttrFieldBefore(prefix, i); ok {
			return suggestContext{kind: sctxValue, field: f, partial: partial}
		}
		field := readIdentBackward(prefix, i)
		if i-len(field)-1 >= 0 && prefix[i-len(field)-1] == '@' {
			return suggestContext{kind: sctxValue, field: "attributes." + field, partial: partial}
		}
		return suggestContext{kind: sctxValue, field: field, partial: partial}
	case '@':
		return suggestContext{kind: sctxField, partial: "@" + partial}
	case ' ', '\t', 0:
		if partial == "" && lastTokenEndsPredicate(prefix) {
			return suggestContext{kind: sctxCombinator, partial: partial}
		}
		return suggestContext{kind: sctxField, partial: partial}
	}
	return suggestContext{kind: sctxField, partial: partial}
}

func readIdentBackward(s string, end int) string {
	return s[parser.SuggestTokenStart(s, end):end]
}

func lastTokenEndsPredicate(s string) bool {
	trimmed := strings.TrimRight(s, " \t")
	if trimmed == "" {
		return false
	}
	last := trimmed[len(trimmed)-1]
	if last == ')' {
		return true
	}
	for i := len(trimmed) - 1; i >= 0; i-- {
		c := trimmed[i]
		if c == ' ' || c == '\t' {
			return false
		}
		if c == ':' {
			return true
		}
	}
	return false
}

func (s *Server) fieldSuggestions(partial string, max int) []suggestionView {
	prefix := strings.ToLower(strings.TrimPrefix(partial, "@"))
	type entry struct {
		text, desc, kind string
	}
	candidates := []entry{
		{"service", "Logical service name", "core"},
		{"level", "Log level", "core"},
		{"host", "Hostname", "core"},
		{"source", "Configured ingest source", "core"},
		{"message", "Log message", "core"},
	}
	if s.facets != nil {
		for _, d := range s.facets.List() {
			if d.Kind == facets.KindBuiltin || !query.FacetFieldValid(d.Field) {
				continue
			}
			candidates = append(candidates, entry{facetQueryField(d), d.DisplayLabel, "custom"})
		}
	}
	// Promoted attributes are fields operators filter on often; offer
	// each one a custom facet doesn't already cover.
	if snap := s.promoted.Snapshot(); snap.Len() > 0 {
		have := make(map[string]bool, len(candidates))
		for _, e := range candidates {
			have[e.text] = true
		}
		for _, f := range snap.Fields() {
			if t := "@" + f.Path(); !have[t] {
				candidates = append(candidates, entry{t, "Promoted attribute (" + string(f.Type) + ")", "custom"})
			}
		}
	}
	out := make([]suggestionView, 0, max)
	for _, e := range candidates {
		t := strings.ToLower(strings.TrimPrefix(e.text, "@"))
		if prefix != "" && !strings.HasPrefix(t, prefix) {
			continue
		}
		out = append(out, suggestionView{Text: e.text, Kind: e.kind, Description: e.desc})
		if len(out) >= max {
			break
		}
	}
	return out
}

func combinatorSuggestions(partial string, max int) []suggestionView {
	upper := strings.ToUpper(partial)
	candidates := []string{"AND", "OR", "NOT"}
	out := make([]suggestionView, 0, len(candidates))
	for _, c := range candidates {
		if upper != "" && !strings.HasPrefix(c, upper) {
			continue
		}
		out = append(out, suggestionView{Text: c, Kind: "combinator"})
		if len(out) >= max {
			break
		}
	}
	return out
}

func (s *Server) valueSuggestions(ctx context.Context, field, partial string, max int) []suggestionView {
	if s.executor == nil || field == "" || !query.FacetSupported(field) || !query.FacetFieldValid(field) {
		return nil
	}
	now := time.Now().UTC()
	req := query.Request{
		From:            now.Add(-time.Hour),
		To:              now,
		MaxTimeRange:    time.Duration(s.maxTimeRange) * time.Second,
		FacetSampleSize: s.facetSampleSize,
		Facets:          []query.FacetSpec{{Name: "_suggest", Field: field, CardinalityCap: max + 1}},
		Limit:           1,
	}
	resp, err := s.executor.Run(ctx, req)
	if err != nil {
		if !query.Expected(err) {
			s.logger.Error("ui value suggestions failed", "err", err)
		}
		return nil
	}
	fr, ok := resp.Facets["_suggest"]
	if !ok {
		return nil
	}
	out := make([]suggestionView, 0, max)
	lower := strings.ToLower(partial)
	for _, v := range fr.Values {
		if lower != "" && !strings.Contains(strings.ToLower(v.Value), lower) {
			continue
		}
		out = append(out, suggestionView{Text: v.Value, Kind: "value", Count: v.Count, HasCount: true})
		if len(out) >= max {
			break
		}
	}
	return out
}
