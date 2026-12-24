package ui

import (
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
)

func quickFilterEvent() eventView {
	return toEventView(query.ResultEvent{
		Timestamp:  time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		Source:     "default",
		Raw:        `{"msg":"hi"}`,
		Attributes: `{"http":{"status_code":500,"ratio":1.5,"big":1.0},"dokku":{"app":"shop-web"},"ok":true,"none":null,"tags":["a"],"empty":{},"a.b":"dotted","has space":"x","label":{"com.dokku.process-type":"web","app.kubernetes.io/name":"api"},"café":"crème","*":"star","":"empty key","id":9223372036854775808}`,
	})
}

func TestQuickFilterType(t *testing.T) {
	t.Parallel()
	ev := quickFilterEvent()
	cases := []struct {
		field string
		want  string
	}{
		{"source", "string"},
		{"host", "string"},
		{"@dokku.app", "string"},
		{"@http.status_code", "number"},
		{"@http.ratio", "number"},
		{"@http.big", "string"}, // 1.0 reads back as 1, so quote it
		{"@id", "string"},       // past int64
		{"@ok", "bool"},
		{"@none", ""},
		{"@tags", ""},
		{"@empty", ""},
		{"@http", ""},
		{"@a.b", ""},       // a dotted top-level key is not the nested path a.b
		{"@has space", ""}, // not the canonical form, which the parser reads back
		{"@missing", ""},
		// #224: keys with dots, spaces or non-ASCII letters.
		{`@"a.b"`, "string"},
		{`@"has space"`, "string"},
		{`@label."com.dokku.process-type"`, "string"},
		{`@label."app.kubernetes.io/name"`, "string"},
		{"@café", "string"},
		{`@"*"`, ""}, // DuckDB can't address a key named *
		{`@""`, ""},
	}
	for _, c := range cases {
		got := newAttrSlotData(ev, c.field, strings.TrimPrefix(c.field, "@"), "").QuickFilterType()
		if got != c.want {
			t.Errorf("QuickFilterType(%s) = %q, want %q", c.field, got, c.want)
		}
	}
}

// TestQuickFilterSlots renders an expanded row and checks the filter and
// exclude buttons and the copy button land in their slots.
func TestQuickFilterSlots(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.render("fragments/result_row.html", quickFilterEvent())
	if err != nil {
		t.Fatal(err)
	}
	html := string(out)
	for _, want := range []string{
		`data-qf-action="filter" data-field="@dokku.app" data-value="shop-web" data-value-type="string" aria-label="Filter to dokku.app:shop-web"`,
		`data-qf-action="exclude" data-field="@http.status_code" data-value="500" data-value-type="number" aria-label="Exclude http.status_code:500"`,
		`data-qf-action="filter" data-field="source" data-value="default"`,
		`data-qf-copy`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("row missing %q", want)
		}
	}
	if strings.Contains(html, `data-field="@tags"`) || strings.Contains(html, `data-field="@none"`) {
		t.Errorf("null and array values must not get filter actions")
	}

	noRaw := quickFilterEvent()
	noRaw.Raw = ""
	out, err = tmpl.render("fragments/result_row.html", noRaw)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "data-qf-copy") {
		t.Errorf("copy button rendered for an event without a raw payload")
	}
}
