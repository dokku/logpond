package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
	"time"
)

var genAnchor = time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)

func TestGenerator_Deterministic(t *testing.T) {
	a, b := NewGenerator(42), NewGenerator(42)
	tsA := a.Timestamps(genAnchor, genAnchor.Add(10*time.Minute), 30)
	tsB := b.Timestamps(genAnchor, genAnchor.Add(10*time.Minute), 30)
	if !slices.EqualFunc(tsA, tsB, time.Time.Equal) {
		t.Fatalf("timestamps differ for the same seed")
	}
	for i, ts := range tsA {
		if !bytes.Equal(a.Line(ts), b.Line(ts)) {
			t.Fatalf("event %d differs for the same seed", i)
		}
	}

	c := NewGenerator(43)
	if bytes.Equal(NewGenerator(42).Line(genAnchor), c.Line(genAnchor)) &&
		bytes.Equal(NewGenerator(42).Line(genAnchor.Add(time.Second)), c.Line(genAnchor.Add(time.Second))) {
		t.Errorf("different seeds produced identical events")
	}
}

func TestGenerator_TimestampsInRangeAndSorted(t *testing.T) {
	g := NewGenerator(1)
	from := genAnchor.Add(17 * time.Second)
	to := genAnchor.Add(time.Hour)
	ts := g.Timestamps(from, to, 40)
	if len(ts) == 0 {
		t.Fatal("no timestamps generated")
	}
	for i, x := range ts {
		if x.Before(from) || !x.Before(to) {
			t.Fatalf("timestamp %s outside [%s, %s)", x, from, to)
		}
		if i > 0 && x.Before(ts[i-1]) {
			t.Fatalf("timestamps not sorted at %d", i)
		}
	}
	// 60 minutes at 40/min peak scaled by the diurnal curve (>= 0.3) and
	// +/-20% jitter: anything far outside this band means the rate math
	// is broken.
	if len(ts) < 60*40*0.3*0.8 || len(ts) > 60*40*1.2 {
		t.Errorf("got %d timestamps for one hour at 40/min", len(ts))
	}
}

func TestGenerator_EventShape(t *testing.T) {
	g := NewGenerator(7)
	seenServices := map[string]bool{}
	seenLevels := map[string]bool{}
	for i, ts := range g.Timestamps(genAnchor, genAnchor.Add(2*time.Hour), 40) {
		var ev map[string]any
		if err := json.Unmarshal(g.Line(ts), &ev); err != nil {
			t.Fatalf("event %d is not valid JSON: %v", i, err)
		}
		for _, k := range []string{"timestamp", "level", "message", "service", "host"} {
			s, ok := ev[k].(string)
			if !ok || s == "" {
				t.Fatalf("event %d missing core field %q: %v", i, k, ev)
			}
		}
		got, err := time.Parse(time.RFC3339Nano, ev["timestamp"].(string))
		if err != nil || !got.Equal(ts) {
			t.Fatalf("event %d timestamp = %v (%v), want %s", i, ev["timestamp"], err, ts)
		}
		svc := ev["service"].(string)
		lvl := ev["level"].(string)
		if !slices.Contains(Services, svc) {
			t.Fatalf("event %d has unknown service %q", i, svc)
		}
		if !slices.Contains(Levels, lvl) {
			t.Fatalf("event %d has unknown level %q", i, lvl)
		}
		seenServices[svc] = true
		seenLevels[lvl] = true

		if _, ok := ev["dokku"].(map[string]any); !ok {
			t.Fatalf("event %d missing dokku attributes: %v", i, ev)
		}
		if svc == "web" {
			http, ok := ev["http"].(map[string]any)
			if !ok {
				t.Fatalf("web event %d missing http attributes: %v", i, ev)
			}
			for _, k := range []string{"method", "endpoint", "status_code"} {
				if _, ok := http[k]; !ok {
					t.Fatalf("web event %d missing http.%s: %v", i, k, ev)
				}
			}
		}
	}
	for _, s := range Services {
		if !seenServices[s] {
			t.Errorf("service %q never generated", s)
		}
	}
	for _, l := range Levels {
		if !seenLevels[l] {
			t.Errorf("level %q never generated", l)
		}
	}
}

func TestGenerator_IncidentRaisesErrors(t *testing.T) {
	countErrors := func(g *Generator) int {
		n := 0
		for _, ts := range g.Timestamps(genAnchor, genAnchor.Add(30*time.Minute), 60) {
			var ev map[string]any
			_ = json.Unmarshal(g.Line(ts), &ev)
			if ev["level"] == "error" {
				n++
			}
		}
		return n
	}
	calm := NewGenerator(9)
	incident := NewGenerator(9)
	incident.SetIncident(genAnchor, genAnchor.Add(30*time.Minute))
	if c, i := countErrors(calm), countErrors(incident); i <= c*2 {
		t.Errorf("incident errors = %d, calm errors = %d; want a clear spike", i, c)
	}
}
