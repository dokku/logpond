package ui

import (
	"strings"
	"testing"
)

// TestSearchPage_RendersAlertSectionInSaveDialog checks #80's Alert
// section sits in the save popover, before its actions, and adds no
// named input the search form would send.
func TestSearchPage_RendersAlertSectionInSaveDialog(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("search.html", pageData{Title: "Search", View: "search", Page: searchPage{}})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	save := strings.Index(html, `id="sq-save-popover"`)
	alert := strings.Index(html, `x-data="savedQueryAlert()"`)
	actions := strings.Index(html[save:], `class="sq-actions"`) + save
	if save < 0 || alert < save || alert > actions {
		t.Fatalf("alert section not inside the save popover before its actions (save=%d alert=%d actions=%d)", save, alert, actions)
	}
	section := html[alert:actions]
	for _, want := range []string{"Alert on this query", `aria-label="Threshold"`, `aria-label="Window"`, `aria-label="Delivery"`, ">Send test<"} {
		if !strings.Contains(section, want) {
			t.Errorf("alert section missing %q", want)
		}
	}
	if strings.Contains(section, ` name="`) {
		t.Errorf("alert section has a named input; the search form would send it")
	}
}

func TestAdminPage_RendersAlertsSection(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	body, err := tmpl.render("admin.html", pageData{Title: "Admin", View: "admin", Page: adminPage{}})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	html := string(body)
	pane := strings.Index(html, `id="alerts-pane"`)
	segments := strings.Index(html, `id="segments-pane"`)
	if pane < 0 || pane < segments {
		t.Fatalf("alerts section missing or before Segments (alerts=%d segments=%d)", pane, segments)
	}
	for _, want := range []string{`x-data="alertsAdmin()"`, "Send test to all", "<th>Last check</th>", "Delete alert"} {
		if !strings.Contains(html[pane:], want) {
			t.Errorf("alerts section missing %q", want)
		}
	}
}
