package ui

import (
	"strings"
	"testing"
)

// #144: the Search results show which open hours were skipped because
// they cannot be read while the disk is full.
func TestResultList_RendersUnavailableBanner(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.render("fragments/result_list.html", resultsView{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "Unavailable time range") {
		t.Fatalf("banner without unavailable segments:\n%s", out)
	}
	out, err = tmpl.render("fragments/result_list.html", resultsView{Unavailable: []string{"202605121300"}})
	if err != nil {
		t.Fatal(err)
	}
	html := string(out)
	for _, want := range []string{`aria-label="Unavailable time range"`, "The open hour 202605121300 is unavailable while the disk is full.", "Its events are safe"} {
		if !strings.Contains(html, want) {
			t.Errorf("missing %q in\n%s", want, html)
		}
	}
}
