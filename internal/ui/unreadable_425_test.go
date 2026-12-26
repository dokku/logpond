package ui

import (
	"math"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
)

// #425: the Admin view's Segments tab names a segment whose file cannot
// be read, the file and what to do.
func TestUnreadable425_AdminNotice(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	f := query.UnreadableFile{ID: "202605121300", Path: "/data/segments/sealed/<x>.parquet", Wrong: "some of its data is damaged or missing", Advice: "put one from a backup in its place"}
	out, err := tmpl.render("admin.html", pageData{Unreadable: []query.UnreadableFile{f}, Page: adminPage{Tab: "segments"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Segment 202605121300 cannot be searched: some of its data is damaged or missing.", "/data/segments/sealed/&lt;x&gt;.parquet", "What to do: put one from a backup in its place."} {
		if !strings.Contains(string(out), want) {
			t.Errorf("missing %q", want)
		}
	}
	out, err = tmpl.render("admin.html", pageData{Page: adminPage{Tab: "segments"}})
	if err != nil || strings.Contains(string(out), "Segments that cannot be read") {
		t.Errorf("the notice shows without a segment: %v", err)
	}
}

// #425: sizes that together pass an int64, as made-up manifests can say,
// stay at the most rather than turn negative.
func TestUnreadable425_SumSizes(t *testing.T) {
	segs := []catalog.Segment{{SizeBytes: math.MaxInt64 - 1}, {SizeBytes: math.MaxInt64 - 1}, {SizeBytes: 5}}
	if n := catalog.SumSizes(segs); n != math.MaxInt64 {
		t.Errorf("the sum is %d", n)
	}
}
