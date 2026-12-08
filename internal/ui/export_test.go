package ui

import (
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
)

func TestExportSearch_Href(t *testing.T) {
	t.Parallel()
	req := query.Request{
		From: time.Date(2026, 5, 12, 13, 35, 0, 0, time.UTC),
		To:   time.Date(2026, 5, 12, 14, 35, 12, 500000000, time.UTC),
	}
	e := newExportSearch(req, `service:api "conn refused"`)
	want := "/api/query/export?format=csv&from=2026-05-12T13%3A35%3A00Z&q=service%3Aapi+%22conn+refused%22&sort=desc&to=2026-05-12T14%3A35%3A12.5Z"
	if got := e.Href("csv"); got != want {
		t.Errorf("Href = %s\nwant   %s", got, want)
	}
	req.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}}
	if got := newExportSearch(req, "").Href("ndjson"); !strings.Contains(got, "sort=asc") || strings.Contains(got, "q=") {
		t.Errorf("asc, no query: %s", got)
	}
	if (exportSearch{}).Ready() || !e.Ready() {
		t.Errorf("Ready wrong")
	}
	if got := e.RowCap(); got != formatCount(query.ExportMaxRows) || !strings.Contains(got, ",") {
		t.Errorf("RowCap = %q", got)
	}
}

func TestExportSlot(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	export := newExportSearch(query.Request{
		From: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
	}, "level:error")
	out, err := tmpl.render("fragments/result_list.html", resultsView{Events: []eventView{sampleEvent()}, Export: export})
	if err != nil {
		t.Fatal(err)
	}
	html := string(out)
	for _, want := range []string{
		`x-data="export47Menu()"`,
		`aria-haspopup="menu" aria-controls="export-menu-list" aria-expanded="false"`,
		`href="/api/query/export?format=ndjson&amp;from=2026-05-12T13%3A00%3A00Z&amp;q=level%3Aerror&amp;sort=desc&amp;to=2026-05-12T14%3A00%3A00Z" download>NDJSON<small>One event per line, raw fields</small>`,
		`format=csv&amp;`,
		`Stops at ` + formatCount(query.ExportMaxRows) + ` rows`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("result list missing %q\n%s", want, html)
		}
	}

	// No menu without rows, or for results without a recorded search.
	for name, view := range map[string]resultsView{
		"no rows":   {Export: export},
		"no search": {Events: []eventView{sampleEvent()}},
	} {
		out, err := tmpl.render("fragments/result_list.html", view)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(out), "export-menu") {
			t.Errorf("%s: export menu rendered", name)
		}
	}
}
