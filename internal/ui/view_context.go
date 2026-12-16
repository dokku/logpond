package ui

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// View in context (PRD §7.12.2): the events just before and after one
// event from the same service and host, ignoring the active search.

const (
	// contextDefaultN is how many events show on each side of the
	// chosen one; "Show more around" adds contextStepN up to contextMaxN.
	contextDefaultN = 10
	contextStepN    = 10
	contextMaxN     = 100
	// contextWindow is how far each side of the event the queries look.
	contextWindow = 15 * time.Minute
	// contextTieHeadroom is how many extra events sharing the chosen
	// event's exact timestamp are fetched so it can still be found
	// among them.
	contextTieHeadroom = 50
)

func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/ui/context", s.handleViewContext)
	})
}

// contextView is the body of fragments/view_context.html.
type contextView struct {
	Before   []eventView
	Original *eventView
	After    []eventView
	// Found is false when the chosen event is no longer stored (or the
	// key did not match): the rows are still the events around its time.
	Found bool

	Service    string
	HasService bool
	Host       string
	HasHost    bool

	TimestampISO     string
	TimestampDisplay string
	N                int
	MoreURL          string
}

// ServiceLabel and HostLabel name the stream in the drawer title and
// the banner, with a placeholder for an event that has no value.
func (v contextView) ServiceLabel() string {
	if v.HasService {
		return v.Service
	}
	return "(no service)"
}

func (v contextView) HostLabel() string {
	if v.HasHost {
		return v.Host
	}
	return "(no host)"
}

// Summary is the banner's count: "10 before and after", or the two
// counts when either side came back short of N.
func (v contextView) Summary() string {
	b, a := len(v.Before), len(v.After)
	if b == v.N && a == v.N {
		return fmt.Sprintf("%d before and after", v.N)
	}
	return fmt.Sprintf("%d before and %d after", b, a)
}

// Empty reports whether there is nothing at all to show.
func (v contextView) Empty() bool {
	return v.Original == nil && len(v.Before) == 0 && len(v.After) == 0
}

// ContextURL is the /ui/context request for this event, which names it
// by its id (#142). A service or host parameter is left out, not sent
// empty, when the event has none.
func (v eventView) ContextURL() string {
	return contextURL(v.TimestampISO, v.ID, v.Service, v.HasService, v.Host, v.HasHost, contextDefaultN)
}

func contextURL(ts, id, service string, hasService bool, host string, hasHost bool, n int) string {
	q := url.Values{}
	q.Set("ts", ts)
	if id != "" {
		q.Set("id", id)
	}
	if hasService {
		q.Set("service", service)
	}
	if hasHost {
		q.Set("host", host)
	}
	if n != contextDefaultN {
		q.Set("n", strconv.Itoa(n))
	}
	return "/ui/context?" + q.Encode()
}

// contextFieldFilter matches events whose field equals value exactly,
// or that have no value for the field when present is false.
func contextFieldFilter(field, value string, present bool) query.Node {
	if !present {
		return query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{
			query.Leaf{Field: field, Op: query.OpExists},
		}}
	}
	return query.Leaf{Field: field, Op: query.OpEq, Value: value, CaseSensitive: true}
}

func (s *Server) handleViewContext(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()
	ts, err := time.Parse(time.RFC3339Nano, params.Get("ts"))
	if err != nil {
		s.renderError(w, http.StatusBadRequest, "bad_request", "invalid or missing ts")
		return
	}
	ts = ts.UTC()
	n := contextDefaultN
	if raw := params.Get("n"); raw != "" {
		v, perr := strconv.Atoi(raw)
		if perr != nil || v < 1 {
			s.renderError(w, http.StatusBadRequest, "bad_request", "invalid n")
			return
		}
		n = min(v, contextMaxN)
	}
	if s.executor == nil {
		s.renderError(w, http.StatusServiceUnavailable, "unavailable", "query engine not configured")
		return
	}

	view := contextView{
		Service:          params.Get("service"),
		HasService:       params.Has("service"),
		Host:             params.Get("host"),
		HasHost:          params.Has("host"),
		TimestampISO:     ts.Format(time.RFC3339Nano),
		TimestampDisplay: ts.Format("15:04:05.000"),
		N:                n,
	}
	filter := query.Group{Op: query.OpAnd, Children: []query.Node{
		contextFieldFilter("service", view.Service, view.HasService),
		contextFieldFilter("host", view.Host, view.HasHost),
	}}
	window := contextWindow
	if s.maxTimeRange > 0 {
		window = min(window, time.Duration(s.maxTimeRange)*time.Second)
	}

	// Strictly earlier events, newest first, then reversed so the list
	// reads oldest to newest. Timestamps are stored to the microsecond.
	before, err := s.executor.Run(r.Context(), query.Request{
		From:   ts.Add(-window),
		To:     ts.Add(-time.Microsecond),
		Filter: filter,
		Sort:   []query.SortKey{{Field: "timestamp", Order: "desc"}},
		Limit:  n,
		Form:   query.FormUI, DisplayLimit: rowMessageBytes,
	})
	if err != nil {
		s.renderQueryError(w, err)
		return
	}
	// The event itself, anything sharing its timestamp, and what follows.
	after, err := s.executor.Run(r.Context(), query.Request{
		From:   ts,
		To:     ts.Add(window),
		Filter: filter,
		Sort:   []query.SortKey{{Field: "timestamp", Order: "asc"}},
		Limit:  n + 1 + contextTieHeadroom,
		Form:   query.FormUI, DisplayLimit: rowMessageBytes,
	})
	if err != nil {
		s.renderQueryError(w, err)
		return
	}

	var earlier []eventView
	for i := len(before.Events) - 1; i >= 0; i-- {
		earlier = append(earlier, toEventView(before.Events[i]))
	}
	later := make([]eventView, 0, len(after.Events))
	for _, ev := range after.Events {
		later = append(later, toEventView(ev))
	}

	// The chosen event is the row stored where its id resolves to now:
	// a row read from its open segment and the same row after the seal
	// both resolve to its current place (#142). A link from before ids
	// (key=) shows the events around its time with nothing marked.
	id := params.Get("id")
	place := ""
	if id != "" {
		if res, err := s.executor.Event(r.Context(), id); err == nil {
			place = res.Event.PlaceKey()
		} else {
			s.logger.Debug("view in context: the chosen event was not found", "err", err)
		}
	}
	at := -1
	for i, ev := range later {
		if !ev.Timestamp.Equal(ts) {
			break
		}
		if place != "" && ev.Place == place {
			at = i
			break
		}
	}
	if at >= 0 {
		// Events sharing the timestamp that sorted ahead of the chosen
		// one count as before it.
		earlier = append(earlier, later[:at]...)
		original := later[at]
		view.Original = &original
		view.Found = true
		later = later[at+1:]
	}
	if len(earlier) > n {
		earlier = earlier[len(earlier)-n:]
	}
	if len(later) > n {
		later = later[:n]
	}
	view.Before = earlier
	view.After = later
	if n < contextMaxN {
		view.MoreURL = contextURL(view.TimestampISO, id, view.Service, view.HasService, view.Host, view.HasHost, min(n+contextStepN, contextMaxN))
	}
	s.renderHTML(w, "fragments/view_context.html", view, http.StatusOK)
}
