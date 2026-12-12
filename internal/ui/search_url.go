package ui

import (
	"html/template"
	"net/http"
	"net/url"
	"strings"

	"github.com/dokku/logpond/internal/query"
)

// Shareable search URLs and the search to live tail handoff (PRD
// §7.12.1, §7.12.4). The search state lives in the GET / query string:
//
//	/?q=service%3Aapi&range=1h&sort=desc
//	/?q=level%3Aerror&range=custom&from=2026-05-12T13:35&to=2026-05-12T14:35&sort=asc
//
// GET / renders that state into the search form and runs the search on
// load. Each search answered by /ui/query sends the state back in an
// HX-Push-Url header (HX-Replace-Url when the browser is already on that
// search), so the address bar, back/forward and copied links follow it.

func init() {
	registerIcons(map[string]template.HTML{
		"link":     lucide(`<path d="M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71"/><path d="M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71"/>`),
		"activity": lucide(`<path d="M22 12h-4l-3 9L9 3l-3 9H2"/>`),
	})
}

// Defaults for a search URL that leaves out the range or the sort. They
// match the form's defaults and the executor's default sort.
const (
	searchDefaultRange = "1h"
	searchDefaultSort  = "desc"
)

// searchRanges are the time_preset values the search form offers.
var searchRanges = map[string]bool{
	"15m": true, "1h": true, "6h": true, "24h": true, "7d": true, "custom": true,
}

// searchURLState is the search state a GET / URL carries.
type searchURLState struct {
	Q string
	// Range is a time_preset value, or "" for the default.
	Range string
	// From and To hold the custom range in the form's datetime-local
	// format. They are set only when Range is "custom".
	From, To string
	// Sort is "asc" or "desc" (timestamp order), or "" for the default.
	Sort string
	// Active is true when the URL carried a query or a time range, so
	// the page runs the search as soon as it loads.
	Active bool
}

// parseSearchURLState reads the search state from a GET / query string.
// Unknown ranges and sorts fall back to the defaults, and a custom range
// needs both a valid from and to.
func parseSearchURLState(v url.Values) searchURLState {
	st := searchURLState{
		Q:    strings.TrimSpace(v.Get("q")),
		Sort: searchSortParam(v.Get("sort")),
	}
	rng := v.Get("range")
	from, to := searchURLTime(v.Get("from")), searchURLTime(v.Get("to"))
	switch {
	case rng == "custom" || (rng == "" && (from != "" || to != "")):
		if from != "" && to != "" {
			st.Range, st.From, st.To = "custom", from, to
		}
	case searchRanges[rng]:
		st.Range = rng
	}
	st.Active = st.Q != "" || st.Range != ""
	return st
}

// searchURLStateFromForm is the state of a search the form submitted.
func searchURLStateFromForm(in queryFormInput) searchURLState {
	v := url.Values{}
	v.Set("q", in.Q)
	v.Set("range", in.TimePreset)
	v.Set("from", in.From)
	v.Set("to", in.To)
	v.Set("sort", in.Sort)
	return parseSearchURLState(v)
}

// Preset is the time_preset the form selects.
func (st searchURLState) Preset() string {
	if st.Range == "" {
		return searchDefaultRange
	}
	return st.Range
}

// SortOrder is the sort the form submits.
func (st searchURLState) SortOrder() string {
	if st.Sort == "" {
		return searchDefaultSort
	}
	return st.Sort
}

// URL is the canonical GET / link for the state. The range and sort are
// always spelled out so a shared link does not depend on the defaults.
func (st searchURLState) URL() string {
	var b strings.Builder
	b.WriteString("/?")
	if st.Q != "" {
		b.WriteString("q=" + url.QueryEscape(st.Q) + "&")
	}
	b.WriteString("range=" + url.QueryEscape(st.Preset()))
	if st.Preset() == "custom" {
		b.WriteString("&from=" + url.QueryEscape(st.From) + "&to=" + url.QueryEscape(st.To))
	}
	b.WriteString("&sort=" + st.SortOrder())
	return b.String()
}

// sameSearch reports whether two states run the same search.
func (st searchURLState) sameSearch(o searchURLState) bool {
	return st.Q == o.Q && st.Preset() == o.Preset() && st.From == o.From && st.To == o.To &&
		st.SortOrder() == o.SortOrder()
}

// setSearchHistoryHeader tells htmx which URL the search just answered
// belongs to. A new search is pushed onto the history; repeating the
// search the browser is already showing (such as the search a shared
// link runs on load) only replaces the URL with its canonical form, so
// back does not land on the same search twice.
func setSearchHistoryHeader(w http.ResponseWriter, r *http.Request, in queryFormInput) {
	st := searchURLStateFromForm(in)
	header := "HX-Push-Url"
	if cur, err := url.Parse(r.Header.Get("HX-Current-URL")); err == nil && r.Header.Get("HX-Current-URL") != "" &&
		(cur.Path == "/" || cur.Path == "") && parseSearchURLState(cur.Query()).sameSearch(st) {
		header = "HX-Replace-Url"
	}
	w.Header().Set(header, st.URL())
}

// searchSortKeys maps the form's sort onto the executor's sort keys. The
// default (newest first) leaves the executor's own default in place.
func searchSortKeys(sort string) []query.SortKey {
	if searchSortParam(sort) == "asc" {
		return []query.SortKey{{Field: "timestamp", Order: "asc"}}
	}
	return nil
}

// timestampOrder is "asc" for a sort on timestamp ascending alone, the
// only sort other than the default the Search view sends, and "" for
// any other.
func timestampOrder(keys []query.SortKey) string {
	if len(keys) == 1 && keys[0].Field == "timestamp" && keys[0].Order == "asc" {
		return "asc"
	}
	return ""
}

func searchSortParam(s string) string {
	if s == "asc" || s == "desc" {
		return s
	}
	return ""
}

// searchURLTime normalizes a from/to value into the datetime-local form
// the search form's inputs accept, or "" when it does not parse. RFC 3339
// values are converted to UTC, the zone the server reads the form in.
func searchURLTime(s string) string {
	t, err := parseLocalOrRFC3339(s)
	if err != nil {
		return ""
	}
	if t.Second() == 0 && t.Nanosecond() == 0 {
		return t.Format("2006-01-02T15:04")
	}
	return t.Format("2006-01-02T15:04:05")
}
