package ingest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// #143: an ingest journal written by main before any of #143 (the
// fixture of internal/schema2test) replays with the new code. The
// journal's format does not change.
func TestJournal_MainFixture(t *testing.T) {
	const fixture = "../schema2test/testdata/main-487c411"
	buf, err := os.ReadFile(filepath.Join(fixture, "events.json"))
	if err != nil {
		t.Fatal(err)
	}
	var events struct {
		Journal []struct {
			Timestamp                                              time.Time
			Service, Level, Message, Host, Source, Attributes, Raw string
		} `json:"journal"`
	}
	if err := json.Unmarshal(buf, &events); err != nil || len(events.Journal) == 0 {
		t.Fatalf("events.json: %d journal events, %v", len(events.Journal), err)
	}
	dir := filepath.Join(t.TempDir(), "ingest-journal")
	if err := os.CopyFS(dir, os.DirFS(filepath.Join(fixture, "data", "ingest-journal"))); err != nil {
		t.Fatal(err)
	}
	j := openJ(t, dir)
	got, err := j.loadChunk()
	if err != nil || len(got) != len(events.Journal) {
		t.Fatalf("replayed %d events, want %d: %v", len(got), len(events.Journal), err)
	}
	for i, want := range events.Journal {
		g := got[i]
		if !g.Timestamp.Equal(want.Timestamp) || g.Service != want.Service || g.Level != want.Level || g.Message != want.Message ||
			g.Host != want.Host || g.Source != want.Source || g.RawLine() != want.Raw {
			t.Errorf("event %d: got %+v", i, g)
		}
		var a, b any
		if err := json.Unmarshal([]byte(EncodeAttributes(g.Attributes)), &a); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(want.Attributes), &b); err != nil {
			t.Fatal(err)
		}
		ab, _ := json.Marshal(a)
		bb, _ := json.Marshal(b)
		if string(ab) != string(bb) {
			t.Errorf("event %d: attributes %s, want %s", i, ab, bb)
		}
	}
}
