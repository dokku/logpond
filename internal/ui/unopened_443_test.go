package ui

import (
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/segments"
)

// #443: the Search results and the Admin view's Segments tab name an open
// hour that needs more memory to open, and the setting to raise.
func TestNeedsMemory443_Notices(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	const id = "202605121300"
	at := time.Date(2026, 5, 12, 13, 10, 0, 0, time.UTC)
	short := segments.UnopenedSegment{ID: id, Since: at, NeedBytes: 500e6, GivenBytes: 462e6, NextTry: at.Add(time.Minute)}
	unknown := segments.UnopenedSegment{ID: id, GivenBytes: 462e6}
	died := segments.UnopenedSegment{ID: id, Since: at, GivenBytes: 462e6, Deaths: 2, Marker: id + ".duckdb.replaying", NextTry: at.Add(time.Hour)}
	waits := segments.UnopenedSegment{ID: id, Since: at, Waits: true, NextTry: at}
	admin := func(u segments.UnopenedSegment) pageData {
		return pageData{Unopened: []unopenedView{viewUnopened(u)}, Page: adminPage{Tab: "segments"}}
	}
	for _, tc := range []struct {
		name, tmpl string
		data       any
		want, not  []string
	}{
		{"results", "fragments/result_list.html", resultsView{NeedsMemory: []string{id}, NeedsMemoryAdvice: short.Advice()},
			[]string{id, "raise memory_limits.duckdb above 462MB"}, nil},
		{"results, the process ended", "fragments/result_list.html", resultsView{NeedsMemory: []string{id}, NeedsMemoryAdvice: died.Advice()},
			[]string{id, "see the Admin view or the log"}, []string{"memory_limits"}},
		{"no notice in results", "fragments/result_list.html", resultsView{}, nil, []string{"with the memory Logpond has"}},
		{"admin", "admin.html", admin(short), []string{id, "above 462MB", "an estimated 500MB", "since 2026-05-12 13:10 UTC", "next try is at 13:11 UTC"}, nil},
		{"admin, the need is not known", "admin.html", admin(unknown), []string{id, "above 462MB"}, []string{"estimated", "since ", "next try"}},
		{"admin, the process ended", "admin.html", admin(died),
			[]string{"ended during each of the last 2 tries", "segments/active/" + id + ".duckdb.replaying", "next try is at 14:10 UTC"}, []string{"Raise <code>"}},
		{"results, it waits for the others", "fragments/result_list.html", resultsView{NeedsMemory: []string{id}, NeedsMemoryAdvice: waits.Advice()},
			[]string{id, "To open it, wait for its turn", "see in the log why their seals fail"}, []string{"memory_limits"}},
		{"admin, it waits for the others", "admin.html", admin(waits),
			[]string{id, "beside the others of its hour", "takes turns with them if their seals fail", "sealing segment failed"}, []string{"Raise <code>", "next try", "0MB"}},
		{"no notice in admin", "admin.html", pageData{Page: adminPage{Tab: "segments"}}, nil, []string{"Segments that need more memory"}},
	} {
		out, err := tmpl.render(tc.tmpl, tc.data)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range tc.want {
			if !strings.Contains(string(out), want) {
				t.Errorf("%s: missing %q", tc.name, want)
			}
		}
		for _, not := range append(tc.not, "disk is full") {
			if strings.Contains(string(out), not) {
				t.Errorf("%s: has %q", tc.name, not)
			}
		}
	}
}
