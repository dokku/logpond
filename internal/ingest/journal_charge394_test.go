package ingest

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// charge394Events are split events of several shapes, the heavily
// escaped ones included: a message of line breaks takes two bytes a
// byte in its line, and one of control bytes six.
func charge394Events(t *testing.T, seed int) []Event {
	t.Helper()
	e := NewExtractor(SourceSpec{Name: "s", Extract: map[string][]string{"message": {"msg"}}})
	var out []Event
	for i, msg := range []string{
		strings.Repeat("plain words ", 80),
		strings.Repeat("\n", 900),
		strings.Repeat("\x01", 900),
		strings.Repeat(`"\`, 450),
		`{"inner":"` + strings.Repeat(`json \"text\" `, 500) + `"}`,
		strings.Repeat("é", 400),
	} {
		line := `{"n":` + strconv.Itoa(seed*10+i) + `,"msg":` + string(AppendCanonicalString(nil, msg)) + `}`
		ev, err := e.Extract([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		if !ev.IsSplit() || ev.Message != msg {
			t.Fatalf("event %d did not split", i)
		}
		out = append(out, ev)
	}
	return out
}

// An event's journal record is within what the event is charged, so
// every event the ring buffer took fits the journal (#394).
func TestEventSize_CoversTheJournalRecord(t *testing.T) {
	for _, ev := range charge394Events(t, 0) {
		for _, e := range []Event{ev, ev.WholeLine()} {
			rec := appendRecord(nil, recEvent, encodeEvent(1, e))
			if int64(len(rec)) > EventSize(e) {
				t.Errorf("split=%v message %.12q: record %d bytes, charged %d", e.IsSplit(), e.Message, len(rec), EventSize(e))
			}
		}
		if EventSize(ev) != EventSize(ev.WholeLine()) {
			t.Errorf("message %.12q: charged %d split and %d whole", ev.Message, EventSize(ev), EventSize(ev.WholeLine()))
		}
	}
}

// A full ring buffer of split events is journalled at a stop, and a
// second full buffer at the next stop, the first still unstored, with
// no event dropped (#394). Before the fix a split event was charged
// one copy of its message, the buffer held about twice the events, and
// the second stop dropped them at the journal's cap.
func TestJournal_TwoStopsOfSplitEventsLoseNone(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	ring := int64(8 << 20)
	var want []string
	for stop := 0; stop < 2; stop++ {
		// What the ring buffer holds when full: events up to its cap.
		buf := NewBuffer(ring)
		var held []Event
		for seed := 0; ; seed++ {
			evs := charge394Events(t, stop*100000+seed)
			if err := buf.Append(evs); err != nil {
				break
			}
			held = append(held, evs...)
		}
		if len(held) < 100 {
			t.Fatalf("the buffer took %d events", len(held))
		}
		j := openJRing(t, dir, ring)
		dropped, err := j.Append(held)
		if err != nil || len(dropped) != 0 {
			t.Fatalf("stop %d: %d of %d events dropped: %v", stop+1, len(dropped), len(held), err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		for _, ev := range held {
			want = append(want, ev.RawLine())
		}
	}
	// Every line comes back, whole.
	j := openJRing(t, dir, ring)
	defer j.Close()
	got := map[string]int{}
	for {
		c, err := j.loadChunk()
		if err != nil {
			t.Fatal(err)
		}
		if len(c) == 0 {
			break
		}
		for _, ev := range c {
			got[ev.RawLine()]++
		}
		storeSome(t, j, c, func(Event) bool { return true })
	}
	for _, line := range want {
		if got[line] != 1 {
			t.Fatalf("line %.40q replayed %d times", line, got[line])
		}
	}
}
