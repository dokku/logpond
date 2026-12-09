package ui

import (
	"net/http"
	"strconv"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

func (s *Server) handleSearchPage(w http.ResponseWriter, r *http.Request) {
	data := pageData{
		Title:   "Search",
		View:    "search",
		Archive: s.archiveInfo,
		Page:    searchPage{URL: parseSearchURLState(r.URL.Query())},
	}
	s.renderHTML(w, "search.html", data, http.StatusOK)
}

func (s *Server) handleTailPage(w http.ResponseWriter, r *http.Request) {
	data := pageData{
		Title:   "Live tail",
		View:    "tail",
		Archive: s.archiveInfo,
		Page:    nil,
	}
	s.renderHTML(w, "tail.html", data, http.StatusOK)
}

// The Admin tabs (#124). Each is its own page at its own URL, so a link
// or a bookmark opens that tab, and the page works without JavaScript.
const (
	adminTabOverview = "overview"
	adminTabAlerts   = "alerts"
	adminTabSegments = "segments"
	adminTabFacets   = "facets"
)

// adminTabs is the tab strip, in display order.
var adminTabs = []struct{ Key, Label, URL string }{
	{adminTabOverview, "Overview", "/admin"},
	{adminTabAlerts, "Alerts", "/admin/alerts"},
	{adminTabSegments, "Segments", "/admin/segments"},
	{adminTabFacets, "Facets", "/admin/facets"},
}

// adminTabHandler serves one Admin tab.
func (s *Server) adminTabHandler(tab string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body := s.buildAdminPage(r, tab)
		title := "Admin"
		for _, t := range adminTabs {
			if t.Key == tab && tab != adminTabOverview {
				title = t.Label + " · Admin"
			}
		}
		data := pageData{
			Title:   title,
			View:    "admin",
			Archive: s.archiveInfo,
			Page:    body,
		}
		s.renderHTML(w, "admin.html", data, http.StatusOK)
	}
}

// buildAdminPage gathers the data of one tab's panes in one pass. Each
// fragment endpoint re-renders only its slice but shares the same
// shaping helpers.
func (s *Server) buildAdminPage(r *http.Request, tab string) adminPage {
	body := adminPage{Tab: tab}
	triggered := s.countTriggeredAlerts(r)
	for _, t := range adminTabs {
		v := adminTabView{Key: t.Key, Label: t.Label, URL: t.URL, Active: t.Key == tab}
		if t.Key == adminTabAlerts {
			v.Count = triggered
		}
		body.Tabs = append(body.Tabs, v)
	}
	switch tab {
	case adminTabOverview:
		body.Retention = retentionView{
			MaxAge:              s.retentionInfo.MaxAge,
			MaxSize:             s.retentionInfo.MaxSize,
			ArchiveBeforeDelete: s.retentionInfo.ArchiveBeforeDelete,
			LastResult:          s.snapshotAdmin().lastRetention,
		}
		body.Archive = s.buildArchiveView()
		body.Storage = s.computeStorage(r)
	case adminTabSegments:
		body.Segments = s.buildSegmentsTable(r, "", 0, defaultSegmentsLimit)
	case adminTabFacets:
		body.Facets = s.buildFacetTable()
		body.SampleSize = s.facetSampleSize
		body.FacetFields = facetFieldSuggestions()
	}
	return body
}

// countTriggeredAlerts is the number of enabled alerts whose last check
// found their rule true, shown on the Alerts tab. It is one small
// catalog read; a failure shows no count rather than failing the page.
func (s *Server) countTriggeredAlerts(r *http.Request) int {
	if s.catalog == nil {
		return 0
	}
	list, err := s.catalog.ListAlerts(r.Context(), true)
	if err != nil {
		s.logger.Warn("admin: list alerts for the tab count", "err", err)
		return 0
	}
	n := 0
	for _, a := range list {
		if a.State == catalog.AlertStateTriggered {
			n++
		}
	}
	return n
}

// defaultSegmentsLimit caps the admin segment table at a value that
// keeps the rendered table reasonable without forcing pagination on
// small deployments.
const defaultSegmentsLimit = 50

// parseQueryInt reads a query parameter as int, with a fallback when
// missing or invalid.
func parseQueryInt(r *http.Request, name string, fallback int) int {
	v := r.URL.Query().Get(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

// snapshotAdmin returns a shallow copy of the cached admin result
// pointers. The mutex protects against concurrent mutation by handlers.
func (s *Server) snapshotAdmin() adminLiveState {
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	return s.adminState
}

func (s *Server) saveRetentionResult(v *retentionResultView) {
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	s.adminState.lastRetention = v
}

func (s *Server) saveVerifyResult(v *verifyResultView) {
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	s.adminState.lastVerify = v
}

func (s *Server) saveTestResult(v *testInvocationView) {
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	s.adminState.lastTest = v
}

// nowUTC is overridable for tests; keeps "Updated at" labels stable.
var nowUTC = func() time.Time { return time.Now().UTC() }

func (s *Server) renderHTML(w http.ResponseWriter, name string, data any, status int) {
	body, err := s.tmpl.render(name, data)
	if err != nil {
		s.logger.Error("template render failed", "name", name, "err", err)
		http.Error(w, "template error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// facetFieldSuggestions lists candidate field paths the Add-facet modal
// can offer as quick picks. Operators may type any path; the list is
// just guidance.
func facetFieldSuggestions() []string {
	return []string{
		"attributes.user.id",
		"attributes.region",
		"attributes.http.endpoint",
		"attributes.http.status",
		"attributes.container_name",
		"attributes.env",
	}
}
