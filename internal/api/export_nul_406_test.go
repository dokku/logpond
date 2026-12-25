package api

import (
	"encoding/csv"
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

// Both export formats write a message holding a NUL whole (#406), and a
// CSV cell that is a formula after its leading NULs is guarded.
func TestExport_NUL(t *testing.T) {
	msgs := []string{"\x00start", "Before\x00After", "end\x00", "\x00", "\x00\x00=HYPERLINK(\"x\")"}
	var evs []ingest.Event
	for i, m := range msgs {
		ev := exportEventAt(i, map[string]any{"k": m})
		ev.Message = m
		evs = append(evs, ev)
	}
	srv := newExportServer(t, evs)

	rr := exportGet(t, srv, url.Values{"format": {"ndjson"}, "sort": {"asc"}})
	if !strings.Contains(rr.Body.String(), `"message":"Before\u0000After"`) {
		t.Errorf("ndjson:\n%s", rr.Body)
	}
	lines := strings.Split(strings.TrimSpace(rr.Body.String()), "\n")
	if len(lines) != len(msgs) {
		t.Fatalf("ndjson: %d lines, want %d", len(lines), len(msgs))
	}
	for i, l := range lines {
		var ev struct{ Message string }
		if err := json.Unmarshal([]byte(l), &ev); err != nil || ev.Message != msgs[i] {
			t.Errorf("ndjson %d: %q, %v; want %q", i, ev.Message, err, msgs[i])
		}
	}

	rr = exportGet(t, srv, url.Values{"format": {"csv"}, "sort": {"asc"}})
	recs, err := csv.NewReader(rr.Body).ReadAll()
	if err != nil || len(recs) != len(msgs)+1 {
		t.Fatalf("csv: %d records, %v", len(recs), err)
	}
	for i, m := range msgs {
		if strings.Contains(m, "=") {
			m = "'" + m
		}
		if got := recs[i+1]; got[5] != m || got[6] != m {
			t.Errorf("csv %d: message %q, attribute %q; want %q", i, got[5], got[6], m)
		}
	}
}
