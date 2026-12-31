package reader_test

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// logpond read finds and writes a message holding a NUL whole from a
// sealed Parquet (#406): JSON and CSV hold the byte, text writes it
// visibly. A CSV cell that is a formula after its leading NULs is guarded.
func TestRead_NUL(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	clock := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, Catalog: cat,
		Now: func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	msgs := []string{"\x00start", "Before\x00After", "end\x00", "Before", "\x00=1+1"}
	var evs []ingest.Event
	for i, m := range msgs {
		evs = append(evs, ingest.Event{Timestamp: clock.Add(time.Duration(i) * time.Second), Source: "default", Level: "info",
			Message: m, Attributes: map[string]any{}, Rest: "{}"})
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Hour)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	seg, err := cat.GetSegment(ctx, "202605121400")
	if err != nil {
		t.Fatal(err)
	}
	paths := []string{seg.LocalPath.String}

	got := map[string]bool{}
	for _, l := range strings.Split(strings.TrimSpace(writeOutput(t, paths, "", "json", 0)), "\n") {
		var ev struct{ Message string }
		if err := json.Unmarshal([]byte(l), &ev); err != nil {
			t.Fatal(err)
		}
		got[ev.Message] = true
	}
	recs, err := csv.NewReader(strings.NewReader(writeOutput(t, paths, "", "csv", 0))).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	cells := map[string]bool{}
	for _, r := range recs[1:] {
		cells[r[5]] = true
	}
	text := writeOutput(t, paths, "", "text", 0)
	if strings.Contains(text, "\x00") {
		t.Errorf("text holds a NUL: %q", text)
	}
	for _, m := range msgs {
		if !got[m] {
			t.Errorf("json misses %q", m)
		}
		if !strings.Contains(text, " "+strings.ReplaceAll(m, "\x00", `\x00`)+"\n") {
			t.Errorf("text misses %q:\n%q", m, text)
		}
		if strings.Contains(m, "=") {
			m = "'" + m
		}
		if !cells[m] {
			t.Errorf("csv misses %q", m)
		}
	}
	out := writeOutput(t, paths, "message:\"before\x00after\"", "json", 0)
	if strings.Count(out, "\n") != 1 || !strings.Contains(out, `"message":"Before\u0000After"`) {
		t.Errorf("filtered: %s", out)
	}
}
