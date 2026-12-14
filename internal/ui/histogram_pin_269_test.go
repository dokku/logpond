package ui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The results pin the range they were read over for the histogram
// (#269): the bounds round-trip to the nanosecond, so the histogram's
// request is the search's exact range.
func TestHistogramPin_SameRangeAsSearch(t *testing.T) {
	t.Parallel()
	s := &Server{maxTimeRange: 86400}
	req, err := s.buildQueryRequest(queryFormInput{TimePreset: "1h", Q: "boom"}, 50)
	if err != nil {
		t.Fatal(err)
	}
	pin := histogramPin(newExportSearch(req, "boom"))
	var vals map[string]string
	if err := json.Unmarshal([]byte(pin), &vals); err != nil {
		t.Fatalf("pin %q: %v", pin, err)
	}
	form := url.Values{}
	for k, v := range vals {
		form.Set(k, v)
	}
	r := httptest.NewRequest(http.MethodPost, "/ui/query/histogram", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	from, to, ok := pinnedRange(r, "1h")
	if !ok {
		t.Fatalf("pin %q not read", pin)
	}
	if from != req.From || to != req.To || from.UnixNano() != req.From.UnixNano() || to.UnixNano() != req.To.UnixNano() {
		t.Errorf("pinned %v - %v, want the search's %v - %v", from, to, req.From, req.To)
	}
	// No range, no pin.
	if p := histogramPin(exportSearch{}); p != "" {
		t.Errorf("pin without a range = %q", p)
	}
}

func TestHistogramSlot_SendsThePin(t *testing.T) {
	t.Parallel()
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 5, 12, 13, 0, 0, 123456789, time.UTC)
	out, err := tmpl.render("fragments/result_list.html", resultsView{Events: []eventView{{}}, Export: exportSearch{From: from, To: from.Add(time.Hour)}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `hx-vals="{&#34;pinned_from&#34;:&#34;2026-05-12T13:00:00.123456789Z&#34;,&#34;pinned_to&#34;:&#34;2026-05-12T14:00:00.123456789Z&#34;}"`) {
		t.Errorf("histogram loader does not pin the range:\n%s", out)
	}
	out, err = tmpl.render("fragments/result_list.html", resultsView{Events: []eventView{{}}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "hx-vals") {
		t.Errorf("histogram loader pins without a range:\n%s", out)
	}
}

// A histogram request with a pin uses it for a preset range, and only
// then: without one, with a custom range, or with one that is not a
// range, it resolves the form as before. The search never reads a pin.
func TestHandleHistogram_Pin(t *testing.T) {
	h := histogramUIServer(t)
	post := func(path string, form url.Values) string {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s %v: status %d", path, form, rr.Code)
		}
		return rr.Body.String()
	}
	attr := func(body, name string) int64 {
		_, rest, ok := strings.Cut(body, name+`="`)
		if !ok {
			t.Fatalf("no %s in:\n%s", name, body)
		}
		v, _, _ := strings.Cut(rest, `"`)
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	now := time.Now().UTC()
	pinFrom, pinTo := now.Add(-30*time.Minute).Truncate(time.Millisecond), now.Truncate(time.Millisecond)
	pinned := url.Values{"time_preset": {"1h"}, "q": {"level:error"},
		"pinned_from": {pinFrom.Format(time.RFC3339Nano)}, "pinned_to": {pinTo.Format(time.RFC3339Nano)}}
	body := post("/ui/query/histogram", pinned)
	if got := attr(body, "data-from"); got != pinFrom.UnixMilli() {
		t.Errorf("pinned histogram from %d, want %d", got, pinFrom.UnixMilli())
	}
	if got := attr(body, "data-to"); got != pinTo.UnixMilli() {
		t.Errorf("pinned histogram to %d, want %d", got, pinTo.UnixMilli())
	}
	for _, c := range []struct {
		name string
		form url.Values
	}{
		{"no pin", url.Values{"time_preset": {"1h"}, "q": {"level:error"}}},
		{"to before from", url.Values{"time_preset": {"1h"}, "q": {"level:error"},
			"pinned_from": {pinTo.Format(time.RFC3339Nano)}, "pinned_to": {pinFrom.Format(time.RFC3339Nano)}}},
	} {
		body := post("/ui/query/histogram", c.form)
		if got := attr(body, "data-from"); got > now.Add(-55*time.Minute).UnixMilli() {
			t.Errorf("%s: histogram from %d, want the last hour's", c.name, got)
		}
	}
	customFrom := now.Add(-2 * time.Hour).Truncate(time.Second)
	custom := url.Values{"time_preset": {"custom"}, "q": {"level:error"},
		"from": {customFrom.Format(time.RFC3339)}, "to": {now.Add(time.Minute).Format(time.RFC3339)},
		"pinned_from": {pinFrom.Format(time.RFC3339Nano)}, "pinned_to": {pinTo.Format(time.RFC3339Nano)}}
	if got := attr(post("/ui/query/histogram", custom), "data-from"); got != customFrom.UnixMilli() {
		t.Errorf("custom range histogram from %d, want the form's %d", got, customFrom.UnixMilli())
	}
	// A pin over max_time_range (24h here) is refused like any range:
	// the strip stays empty.
	wide := url.Values{"time_preset": {"1h"}, "q": {"level:error"},
		"pinned_from": {now.Add(-48 * time.Hour).Format(time.RFC3339Nano)}, "pinned_to": {pinTo.Format(time.RFC3339Nano)}}
	if body := post("/ui/query/histogram", wide); strings.Contains(body, "eventHistogram") {
		t.Errorf("a pin over max_time_range drew a histogram:\n%s", body)
	}
	// The search resolves its preset, whatever pin it is sent.
	search := post("/ui/query", pinned)
	_, rest, ok := strings.Cut(search, `pinned_from&#34;:&#34;`)
	if !ok {
		t.Fatalf("results carry no pin:\n%s", search)
	}
	v, _, _ := strings.Cut(rest, "&#34;")
	got, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		t.Fatal(err)
	}
	if got.Before(now.Add(-61*time.Minute)) || got.After(time.Now().Add(-59*time.Minute)) {
		t.Errorf("search pinned %v, want its own last hour", got)
	}
}
