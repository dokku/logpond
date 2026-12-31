package query_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// Every id the live tail mints for a stored event resolves to that event
// while its hour is open and after it seals: a late event stored in a
// -late- segment, two events alike in every column but raw, and a
// timestamp with a nanosecond part, which storage truncates (#142).
func TestTailEventID_Resolves(t *testing.T) {
	e := newLateEnv(t, hm(15, 10))
	ns := hm(15, 5).Add(123456789 * time.Nanosecond)
	evs := []ingest.Event{
		rawEvent(ns, `{"n":1}`, "api"),
		rawEvent(ns, `{"n":2}`, "api"),
		// 14:00 was never opened: late.
		rawEvent(hm(14, 45), `{"late":true}`, "api"),
	}
	e.flush(evs...)
	ids := make([]string, len(evs))
	for i, ev := range evs {
		ids[i] = query.TailEventID(ev)
	}
	if ids[0] == ids[1] {
		t.Fatal("events that differ in raw share an id")
	}
	check := func(state string) {
		t.Helper()
		for i, id := range ids {
			res, err := e.exec.Event(e.ctx, id)
			if err != nil {
				t.Fatalf("%s: event %d: %v", state, i, err)
			}
			if res.Event.Raw != evs[i].RawLine() || res.Matches != 1 {
				t.Errorf("%s: event %d: raw %q, matches %d", state, i, res.Event.Raw, res.Matches)
			}
		}
	}
	check("open")
	e.clock = hm(16, 30)
	if _, err := e.mgr.SealOnce(e.ctx); err != nil {
		t.Fatal(err)
	}
	check("sealed")
}

// A live event's attributes are shared by every client, so cutting them
// for a frame copies the map and leaves the original whole.
func TestCutSharedAttributes(t *testing.T) {
	long := strings.Repeat("x", 300)
	attrs := map[string]any{"a": long, "n": map[string]any{"b": []any{long, 1.0}}, "short": "s"}
	before := map[string]any{"a": long, "n": map[string]any{"b": []any{long, 1.0}}, "short": "s"}
	got, cut := query.CutSharedAttributes(attrs, 256)
	if !reflect.DeepEqual(attrs, before) {
		t.Fatal("the shared map was changed")
	}
	if len(got["a"].(string)) > 256 || len(cut) != 2 || cut["a"] != 300 || cut["n.b.0"] != 300 {
		t.Errorf("cut %v", cut)
	}
	small := map[string]any{"short": "s"}
	if got, cut := query.CutSharedAttributes(small, 256); cut != nil || reflect.ValueOf(got).Pointer() != reflect.ValueOf(small).Pointer() {
		t.Error("a map with nothing to cut was copied")
	}
}
