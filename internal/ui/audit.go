package ui

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/go-chi/chi/v5"
)

// #157: the Admin Audit log tab (design AuditLog B plus A's Export
// CSV). Its state lives in the URL (?q=&range=&entry=), like Search.
func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/admin/audit", s.adminTabHandler(adminTabAudit))
		r.Get("/ui/admin/audit", s.handleAuditResults)
		r.Get("/ui/admin/audit/{id}", s.handleAuditEntry)
	})
}

// auditRanges are the time-range choices; the first is the default.
var auditRanges = []struct{ Key, Label string }{
	{"7d", "Last 7 days"},
	{"1h", "Last hour"},
	{"24h", "Last 24 hours"},
	{"30d", "Last 30 days"},
	{"90d", "Last 90 days"},
	{"all", "All kept"},
}

func auditRangeDuration(key string) time.Duration {
	switch key {
	case "1h":
		return time.Hour
	case "24h":
		return 24 * time.Hour
	case "30d":
		return 30 * 24 * time.Hour
	case "90d":
		return 90 * 24 * time.Hour
	case "all":
		return 100 * 365 * 24 * time.Hour
	}
	return 7 * 24 * time.Hour
}

// auditRangeOption is one select option.
type auditRangeOption struct {
	Key, Label string
	Selected   bool
}

// auditFacetValue is one checkbox in the sidebar.
type auditFacetValue struct {
	Value   string
	Label   string
	Count   int64
	Checked bool
	// Toggle is the URL the checkbox goes to: the query with the
	// field:value term added or removed.
	Toggle string
}

// auditFacet is one sidebar group.
type auditFacet struct {
	Title  string
	Field  string
	Values []auditFacetValue
	More   int64
}

// auditRow is one entry in the results table.
type auditRow struct {
	ID       int64
	At       time.Time
	Who      string
	WhoMuted bool // system, anonymous or a deleted user
	Action   string
	Failed   bool
	Repeat   int
	Target   string
	IP       string
	Selected bool
	URL      string // the page with this entry open
	Fragment string // the side panel fragment
}

// auditDiffLine is one line of the side panel's diff.
type auditDiffLine struct {
	Sign string // "-", "+" or " "
	Text string
}

// auditEntry is the side panel.
type auditEntry struct {
	ID        int64
	Action    string
	Failed    bool
	At        time.Time
	LastAt    *time.Time
	Repeat    int
	Who       string
	WhoMuted  bool
	Role      string
	Method    string
	TokenName string
	Target    string
	OnlyURL   string // "Show only <target>"
	IP        string
	Request   string
	Status    int
	Code      string
	Diff      []auditDiffLine
	Other     []auditDiffLine // details that aren't before/after
	CloseURL  string
}

// auditPane is the Audit log tab body.
type auditPane struct {
	Q          string
	Range      string
	Ranges     []auditRangeOption
	Rows       []auditRow
	Total      int64
	Retention  string
	Facets     []auditFacet
	Entry      *auditEntry
	OlderURL   string // the Load older fragment URL, or ""
	ExportURL  string
	Error      string
	Before     int64
	AppendOnly bool // a Load older response: rows only
}

// auditURL builds the page or fragment URL for a state.
func auditURL(base, q, rng string, extra url.Values) string {
	v := url.Values{}
	if q != "" {
		v.Set("q", q)
	}
	if rng != "" && rng != auditRanges[0].Key {
		v.Set("range", rng)
	}
	for k, vals := range extra {
		for _, x := range vals {
			v.Add(k, x)
		}
	}
	if len(v) == 0 {
		return base
	}
	return base + "?" + v.Encode()
}

func (s *Server) buildAuditPane(r *http.Request) auditPane {
	qv := r.URL.Query()
	pane := auditPane{Q: strings.TrimSpace(qv.Get("q")), Range: qv.Get("range")}
	if pane.Range == "" {
		pane.Range = auditRanges[0].Key
	}
	for _, o := range auditRanges {
		pane.Ranges = append(pane.Ranges, auditRangeOption{Key: o.Key, Label: o.Label, Selected: o.Key == pane.Range})
	}
	if s.audit != nil {
		pane.Retention = humanDays(s.audit.Retention())
	}
	now := time.Now().UTC()
	req := audit.SearchRequest{Query: pane.Q, From: now.Add(-auditRangeDuration(pane.Range)), To: now.Add(time.Minute), Facets: true}
	if b, err := strconv.ParseInt(qv.Get("before"), 10, 64); err == nil && b > 0 {
		req.Before = b
		pane.Before = b
	}
	from := url.Values{"from": {req.From.Format(time.RFC3339)}}
	pane.ExportURL = auditURL("/api/admin/audit/export", pane.Q, "", from)
	if s.auditReader == nil {
		pane.Error = "The audit log is not available."
		return pane
	}
	res, err := audit.Search(r.Context(), s.auditReader, req)
	if err != nil {
		var qe audit.QueryError
		switch {
		case errors.As(err, &qe):
			pane.Error = "Query problem: " + qe.Msg
		case errors.Is(err, audit.ErrFilterTooDeep):
			pane.Error = "The query is nested too deeply."
		default:
			pane.Error = s.internalError("searching the audit log", err)
		}
		return pane
	}
	pane.Total = res.Total
	entryID, _ := strconv.ParseInt(qv.Get("entry"), 10, 64)
	exists := s.auditActorExists(r, res.Events)
	for _, e := range res.Events {
		pane.Rows = append(pane.Rows, s.auditRowFor(e, pane, entryID, exists))
	}
	if res.NextBefore > 0 {
		pane.OlderURL = auditURL("/ui/admin/audit", pane.Q, pane.Range, url.Values{"before": {strconv.FormatInt(res.NextBefore, 10)}})
	}
	pane.Facets = auditFacets(pane, res.Facets)
	if entryID > 0 {
		if e, err := s.auditReader.GetAuditEvent(r.Context(), entryID); err == nil {
			pane.Entry = s.auditEntryFor(r, e, pane)
		}
	}
	return pane
}

func humanDays(d time.Duration) string {
	days := int(d / (24 * time.Hour))
	if days == 1 {
		return "1 day"
	}
	return strconv.Itoa(days) + " days"
}

func (s *Server) auditActorExists(r *http.Request, events []catalog.AuditEvent) map[string]catalog.User {
	out := map[string]catalog.User{}
	if s.catalog == nil {
		return out
	}
	seen := map[string]bool{}
	for _, e := range events {
		if e.ActorUserID == "" || seen[e.ActorUserID] {
			continue
		}
		seen[e.ActorUserID] = true
		if u, err := s.catalog.GetUser(r.Context(), e.ActorUserID); err == nil {
			out[u.ID] = u
		}
	}
	return out
}

// auditWho is the Who column: deleted users read "deleted user
// (<name>)", and system, anonymous and deleted users are muted.
func auditWho(e catalog.AuditEvent, users map[string]catalog.User) (string, bool) {
	if e.ActorUserID != "" {
		if _, ok := users[e.ActorUserID]; !ok {
			return "deleted user (" + e.ActorName + ")", true
		}
	}
	muted := e.ActorKind == audit.KindSystem || e.ActorKind == audit.KindAnonymous
	return e.ActorName, muted
}

func auditTarget(e catalog.AuditEvent) string {
	switch {
	case e.TargetName != "" && e.TargetType != "":
		return e.TargetType + " " + e.TargetName
	case e.TargetName != "":
		return e.TargetName
	case e.TargetID != "" && e.TargetType != "":
		return e.TargetType + " " + e.TargetID
	}
	return e.TargetType
}

func (s *Server) auditRowFor(e catalog.AuditEvent, pane auditPane, selected int64, users map[string]catalog.User) auditRow {
	who, muted := auditWho(e, users)
	id := strconv.FormatInt(e.ID, 10)
	return auditRow{ID: e.ID, At: e.At, Who: who, WhoMuted: muted, Action: e.Action, Failed: e.Outcome == audit.OutcomeFailure,
		Repeat: e.RepeatCount, Target: auditTarget(e), IP: e.ClientIP, Selected: e.ID == selected,
		URL:      auditURL("/admin/audit", pane.Q, pane.Range, url.Values{"entry": {id}}),
		Fragment: auditURL("/ui/admin/audit/"+id, pane.Q, pane.Range, nil)}
}

// quoteValue quotes a facet value for the query when it needs it.
func quoteValue(v string) string {
	if v != "" && !strings.ContainsAny(v, " \t\"():") {
		return v
	}
	return strconv.Quote(v)
}

func auditFacets(pane auditPane, facets map[string]audit.FacetCounts) []auditFacet {
	var out []auditFacet
	for _, f := range []struct{ key, title string }{{"who", "Who"}, {"action", "Action"}, {"result", "Result"}} {
		fc, ok := facets[f.key]
		if !ok {
			continue
		}
		g := auditFacet{Title: f.title, Field: f.key, More: fc.More}
		for _, v := range fc.Values {
			term := f.key + ":" + quoteValue(v.Value)
			checked := strings.Contains(" "+pane.Q+" ", " "+term+" ")
			q := pane.Q
			if checked {
				q = strings.TrimSpace(strings.Join(strings.Fields(strings.Replace(" "+q+" ", " "+term+" ", " ", 1)), " "))
			} else {
				q = strings.TrimSpace(q + " " + term)
			}
			label := v.Value
			if f.key == "result" && v.Value == "success" {
				label = "succeeded"
			}
			g.Values = append(g.Values, auditFacetValue{Value: v.Value, Label: label, Count: v.Count, Checked: checked,
				Toggle: auditURL("/admin/audit", q, pane.Range, nil)})
		}
		out = append(out, g)
	}
	return out
}

func formatDetailValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case nil:
		return "null"
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// auditDiff renders before/after as diff lines: unchanged identity
// keys plain, removed values "-" and new values "+".
func auditDiff(details map[string]any) (diff, other []auditDiffLine) {
	before, _ := details["before"].(map[string]any)
	after, _ := details["after"].(map[string]any)
	keys := map[string]any{}
	for k := range before {
		keys[k] = nil
	}
	for k := range after {
		keys[k] = nil
	}
	for _, k := range sortedKeys(keys) {
		b, hasB := before[k]
		a, hasA := after[k]
		bs, as := formatDetailValue(b), formatDetailValue(a)
		switch {
		case hasB && hasA && bs == as:
			diff = append(diff, auditDiffLine{" ", k + ": " + bs})
		default:
			if hasB {
				diff = append(diff, auditDiffLine{"-", k + ": " + bs})
			}
			if hasA {
				diff = append(diff, auditDiffLine{"+", k + ": " + as})
			}
		}
	}
	for _, k := range sortedKeys(details) {
		if k == "before" || k == "after" {
			continue
		}
		other = append(other, auditDiffLine{" ", k + ": " + formatDetailValue(details[k])})
	}
	return diff, other
}

func (s *Server) auditEntryFor(r *http.Request, e catalog.AuditEvent, pane auditPane) *auditEntry {
	users := s.auditActorExists(r, []catalog.AuditEvent{e})
	who, muted := auditWho(e, users)
	en := &auditEntry{ID: e.ID, Action: e.Action, Failed: e.Outcome == audit.OutcomeFailure, At: e.At, Repeat: e.RepeatCount,
		Who: who, WhoMuted: muted, Method: e.AuthMethod, TokenName: e.TokenName, Target: auditTarget(e), IP: e.ClientIP,
		Request: e.Request, Status: e.Status, Code: e.ErrorCode,
		CloseURL: auditURL("/admin/audit", pane.Q, pane.Range, nil)}
	if u, ok := users[e.ActorUserID]; ok {
		en.Role = roleLabel(u.Role)
	}
	if e.LastAt.Valid {
		t := e.LastAt.Time
		en.LastAt = &t
	}
	if e.TargetID != "" {
		en.OnlyURL = auditURL("/admin/audit", fmt.Sprintf("target_id:%s", quoteValue(e.TargetID)), pane.Range, nil)
	} else if e.TargetName != "" {
		en.OnlyURL = auditURL("/admin/audit", fmt.Sprintf("target:%s", quoteValue(e.TargetName)), pane.Range, nil)
	}
	if e.DetailsJSON != "" {
		var details map[string]any
		if json.Unmarshal([]byte(e.DetailsJSON), &details) == nil {
			en.Diff, en.Other = auditDiff(details)
		}
	}
	return en
}

// handleAuditResults is the results and sidebar fragment; with
// ?before= it is the next page of rows for Load older.
func (s *Server) handleAuditResults(w http.ResponseWriter, r *http.Request) {
	noStore(w)
	pane := s.buildAuditPane(r)
	if pane.Before > 0 {
		pane.AppendOnly = true
		s.renderHTML(w, "fragments/audit_rows.html", pane, http.StatusOK)
		return
	}
	w.Header().Set("HX-Push-Url", auditURL("/admin/audit", pane.Q, pane.Range, nil))
	s.renderHTML(w, "fragments/audit_pane.html", pane, http.StatusOK)
}

// handleAuditEntry is the side panel fragment.
func (s *Server) handleAuditEntry(w http.ResponseWriter, r *http.Request) {
	noStore(w)
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil || s.auditReader == nil {
		http.NotFound(w, r)
		return
	}
	e, err := s.auditReader.GetAuditEvent(r.Context(), id)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	qv := r.URL.Query()
	pane := auditPane{Q: qv.Get("q"), Range: qv.Get("range")}
	w.Header().Set("HX-Replace-Url", auditURL("/admin/audit", pane.Q, pane.Range, url.Values{"entry": {strconv.FormatInt(id, 10)}}))
	s.renderHTML(w, "fragments/audit_entry.html", s.auditEntryFor(r, e, pane), http.StatusOK)
}
