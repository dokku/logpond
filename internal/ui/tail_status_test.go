package ui

import (
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ws"
)

// The tail's status fragment shows the counts, the sampling chip and
// banner, the paused banner and the queue line, each only in its state,
// and clears them when a frame says sampling stopped (#142).
func TestTailStatus_States(t *testing.T) {
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	r := htmlStreamRenderer{tmpl: tmpl}
	render := func(st ws.Status) string {
		t.Helper()
		st.Subscribed, st.RateCap, st.ByteCap = true, 100, 1<<20
		return string(r.Status(st))
	}

	sampling := render(ws.Status{
		RateCapped: true, EventsDropped: 5214,
		Sampling: ws.SamplingStatus{Active: true, Ratio: 0.123, Reason: "events", MatchedPerSecond: 812, SentPerSecond: 100},
	})
	for _, want := range []string{
		`id="tail-status" class="tail-status" role="status"`, `hx-swap-oob="true"`, `id="tail-banner"`,
		"Sampling about 1 in 8", "<b>812</b> matched/s", "<b>100</b> shown/s", "<b>5,214</b> not shown",
		`class="rh39 rh39-warn"`, "about 812 a second against a cap of 100", "random sample of about 1 in 8",
	} {
		if !strings.Contains(sampling, want) {
			t.Errorf("sampling: missing %q", want)
		}
	}

	bytes := render(ws.Status{Sampling: ws.SamplingStatus{Active: true, Ratio: 0.25, Reason: "bytes", MatchedPerSecond: 400, MatchedBytesPerSecond: 4 << 20}})
	if !strings.Contains(bytes, "about 4.0 MB of events a second, more than its cap of 1.0 MB a second") || !strings.Contains(bytes, "about 1 in 4,") {
		t.Errorf("bytes: %s", bytes)
	}

	// From 50% up the sample is a percentage, never "1 in 1"; with
	// nothing sent it says so (#142 review N1).
	for ratio, want := range map[float64]string{0.7: "Sampling about 70%", 0.995: "Sampling about 99%", 0.5: "Sampling about 50%", 0.4: "Sampling about 1 in 3", 0: "Sampling: none shown"} {
		out := render(ws.Status{Sampling: ws.SamplingStatus{Active: true, Ratio: ratio, Reason: "events"}})
		if !strings.Contains(out, want) || strings.Contains(out, "1 in 1<") || strings.Contains(out, "1 in 1,") {
			t.Errorf("ratio %v: missing %q", ratio, want)
		}
	}
	if out := render(ws.Status{Sampling: ws.SamplingStatus{Active: true, Ratio: 0}}); !strings.Contains(out, "None are being shown right now.") {
		t.Errorf("ratio 0 banner: %s", out)
	}

	under := render(ws.Status{Sampling: ws.SamplingStatus{Ratio: 1, MatchedPerSecond: 23, SentPerSecond: 23}})
	if !strings.Contains(under, "cap <b>100</b>/s") || strings.Contains(under, "Sampling about") || strings.Contains(under, "rh39") {
		t.Errorf("under the cap: %s", under)
	}

	paused := render(ws.Status{Paused: true, PausedDropped: 3016, EventsDropped: 3016})
	for _, want := range []string{"<b>3,016</b> new while paused", "Paused. <b>3,016</b> new events matched and were not sent.", `x-on:click="resume()"`} {
		if !strings.Contains(paused, want) {
			t.Errorf("paused: missing %q", want)
		}
	}
	if strings.Contains(paused, "Sampling about") {
		t.Errorf("paused shows the sampling chip: %s", paused)
	}

	// Raw queue drops get their own line; only the share estimated to
	// have matched counts as not shown.
	queue := render(ws.Status{EventsDropped: 10, QueueDropped: 1000, QueueDroppedMatching: 100,
		Sampling: ws.SamplingStatus{Active: true, Ratio: 0.5, Reason: "queue", MatchedPerSecond: 100, SentPerSecond: 100}})
	for _, want := range []string{"<b>1,000</b> events skipped before filtering: this view can't keep up.", "<b>110</b> not shown", "skipped before the filter"} {
		if !strings.Contains(queue, want) {
			t.Errorf("queue: missing %q", want)
		}
	}
	// Once the queue keeps up, the line goes; the count stays in the
	// not shown total.
	caughtUp := render(ws.Status{EventsDropped: 10, QueueDropped: 1000, QueueDroppedMatching: 100, Sampling: ws.SamplingStatus{Ratio: 1}})
	if strings.Contains(caughtUp, "skipped before filtering") || !strings.Contains(caughtUp, "<b>110</b> not shown") {
		t.Errorf("caught up: %s", caughtUp)
	}
}

// A tail row is a search row: the start of the message, a size tag when
// the message is over 4KB, and a detail that loads from /ui/event/{id};
// attributes and raw are not sent.
func TestTailEvent_RowExpandsLikeSearch(t *testing.T) {
	tmpl, err := loadTemplates(assets)
	if err != nil {
		t.Fatal(err)
	}
	r := htmlStreamRenderer{tmpl: tmpl}
	ev := ingest.Event{
		Timestamp: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC), Service: "api", Source: "default",
		Message: strings.Repeat("m", 10_000), Rest: `{"secret_raw":"` + strings.Repeat("r", 100) + `"}`,
		Attributes: map[string]any{"secret_attr": "v"},
	}
	out := string(r.Event(ws.EventFrame{Event: ev, ID: "ev1.abc"}))
	for _, want := range []string{`hx-swap-oob="afterbegin:#tail-rows"`, `hx-get="/ui/event/ev1.abc"`, `class="lp142-size"`, "9.8 KB"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(out, "secret_raw") || strings.Contains(out, "secret_attr") || strings.Contains(out, strings.Repeat("m", 300)) {
		t.Errorf("the row carries more than the preview: %d bytes", len(out))
	}
}
