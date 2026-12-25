package audit

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

var repeats412Start = time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

type repeats412Details struct {
	Queries      []string `json:"queries"`
	MoreQueries  bool     `json:"more_queries"`
	OtherClients bool     `json:"other_clients"`
	OtherUsers   bool     `json:"other_users"`
}

func repeats412Parse(t *testing.T, e catalog.AuditEvent) repeats412Details {
	t.Helper()
	var d repeats412Details
	if err := json.Unmarshal([]byte(e.DetailsJSON), &d); err != nil || d.Queries == nil {
		t.Fatalf("details %.200s: %v", e.DetailsJSON, err)
	}
	return d
}

func repeats412Add(p *repeats, user, ip, query string, at time.Time) (bool, []catalog.AuditEvent) {
	return p.add(catalog.AuditEvent{At: at, ActorName: user, ClientIP: ip, AuthMethod: MethodSession, RepeatCount: 1}, user, ip, query, at)
}

// Each user has a window of its own, and a window that ends gives a row
// for what wasn't written as it happened.
func TestRepeats412_Windows(t *testing.T) {
	var p repeats
	start := repeats412Start
	for i := range 8 {
		if write, closed := repeats412Add(&p, "a", "ip", "", start.Add(time.Duration(i)*time.Second)); write != (i < 5) || len(closed) != 0 {
			t.Errorf("event %d: written %v, closed %v", i, write, closed)
		}
	}
	if write, _ := repeats412Add(&p, "b", "ip", "", start.Add(9*time.Second)); !write {
		t.Error("a's exports hold back b's")
	}
	if out := p.tick(start.Add(9*time.Minute), false); len(out) != 0 {
		t.Errorf("rows before the window ends: %+v", out)
	}
	// The next event can come before the tick that would end the window.
	write, closed := repeats412Add(&p, "a", "ip", "", start.Add(10*time.Minute))
	if !write || len(closed) != 1 || closed[0].RepeatCount != 3 || !closed[0].At.Equal(start.Add(5*time.Second)) || !closed[0].LastAt.Time.Equal(start.Add(7*time.Second)) {
		t.Errorf("after the window: written %v, closed %+v", write, closed)
	}
	if out := p.tick(start.Add(time.Hour), false); len(out) != 0 || len(p.windows) != 0 || p.rows != 0 {
		t.Errorf("rows for windows that merged nothing: %+v, %d windows and %d rows left", out, len(p.windows), p.rows)
	}
}

// A merged row holds one client's events. Past the limit on rows they
// share one that names no client.
func TestRepeats412_Clients(t *testing.T) {
	var p repeats
	for i := range 105 {
		ip := fmt.Sprintf("192.0.2.%d", i%50)
		if i < 5 {
			ip = "first"
		}
		repeats412Add(&p, "a", ip, "q "+ip, repeats412Start.Add(time.Duration(i)*time.Second))
	}
	out := p.tick(repeats412Start, true)
	total := 0
	for i, e := range out {
		d := repeats412Parse(t, e)
		total += e.RepeatCount
		if other := i == maxMergedClients; d.OtherClients != other || (e.ClientIP == "") != other || (e.AuthMethod == MethodNone) != other || e.ActorName != "a" {
			t.Errorf("row %d = %+v", i, e)
		} else if !other && (e.RepeatCount != 2 || len(d.Queries) != 1 || d.Queries[0] != "q "+e.ClientIP) {
			t.Errorf("row %d credits %s with %v, %d times", i, e.ClientIP, d.Queries, e.RepeatCount)
		}
	}
	if len(out) != maxMergedClients+1 || total != 100 {
		t.Errorf("%d rows for %d events", len(out), total)
	}
}

func TestRepeats412_Queries(t *testing.T) {
	run := func(queries ...string) (string, repeats412Details) {
		var p repeats
		for range repeatsWritten {
			repeats412Add(&p, "a", "ip", "written", repeats412Start)
		}
		for _, q := range queries {
			repeats412Add(&p, "a", "ip", q, repeats412Start)
		}
		out := p.tick(repeats412Start, true)
		if len(out) != 1 || out[0].RepeatCount != len(queries) {
			t.Fatalf("rows = %+v", out)
		}
		return out[0].DetailsJSON, repeats412Parse(t, out[0])
	}
	if _, d := run("x", "", "x", "y"); strings.Join(d.Queries, "|") != "x||y" || d.MoreQueries {
		t.Errorf("details = %+v", d)
	}
	var many, wide []string
	for i := range 30 {
		many = append(many, fmt.Sprint("q", i))
		wide = append(wide, fmt.Sprint(i, strings.Repeat("<", 5000)))
	}
	if _, d := run(many...); len(d.Queries) != maxMergedQueries || !d.MoreQueries {
		t.Errorf("30 queries: %+v", d)
	}
	// Queries that JSON makes longer must not push the details over their
	// limit, which would drop all of them.
	if raw, d := run(wide...); len(raw) > maxDetailsBytes || len(d.Queries) == 0 || !d.MoreQueries {
		t.Errorf("long queries: %d bytes, %d queries", len(raw), len(d.Queries))
	}
}

// Many users at once can't hold more than maxWindows windows; what is
// past that is still counted.
func TestRepeats412_Cap(t *testing.T) {
	var p repeats
	for i := range maxWindows + 10 {
		repeats412Add(&p, fmt.Sprint("u", i), "ip", "q", repeats412Start)
	}
	if len(p.windows) != maxWindows {
		t.Errorf("%d windows", len(p.windows))
	}
	out := p.tick(repeats412Start.Add(repeatsWindow), false)
	if len(out) != 1 || out[0].RepeatCount != 10 || out[0].ActorName != "system" || out[0].ClientIP != "" || !repeats412Parse(t, out[0]).OtherUsers {
		t.Errorf("rows = %+v", out)
	}
	if write, _ := repeats412Add(&p, "later", "ip", "q", repeats412Start.Add(repeatsWindow)); !write {
		t.Error("an export after the windows ended isn't written")
	}
}
