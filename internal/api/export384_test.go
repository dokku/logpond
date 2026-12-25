package api

import (
	"encoding/csv"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

// exportAttributeCells exports events as CSV, oldest first, and returns
// the attribute cells of every record, the header included.
func exportAttributeCells(t *testing.T, srv *Server) [][]string {
	t.Helper()
	rr := exportGet(t, srv, url.Values{"format": {"csv"}, "sort": {"asc"}})
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	records, err := csv.NewReader(strings.NewReader(rr.Body.String())).ReadAll()
	if err != nil {
		t.Fatalf("parse csv: %v\n%s", err, rr.Body)
	}
	for i, rec := range records {
		records[i] = rec[len(exportCoreColumns):]
	}
	return records
}

func checkAttributeCells(t *testing.T, got, want [][]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("records = %d, want %d: %q", len(got), len(want), got)
	}
	for row := range want {
		if strings.Join(got[row], "|") != strings.Join(want[row], "|") {
			t.Errorf("row %d = %q, want %q", row, got[row], want[row])
		}
	}
}

// #384: an event that holds a key with a dot and the same path nested
// keeps both values, in columns named in the quoted path form. The
// other columns keep their names and order, and events that hold one of
// the two fill that path's column.
func TestExport_CSVCollidingAttributeColumns(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{
		exportEventAt(0, map[string]any{"a.b": 1, "a": map[string]any{"b": 2}, "a.a": "x", "a.c": "y"}),
		exportEventAt(1, map[string]any{"a.b": 3}),
		exportEventAt(2, map[string]any{"a": map[string]any{"b": 4}, "label": map[string]any{"com.dokku.app-name": "web"}}),
	})
	want := [][]string{
		{"attributes.a.a", `attributes."a.b"`, "attributes.a.b", "attributes.a.c", "attributes.label.com.dokku.app-name"},
		{"x", "1", "2", "y", ""},
		{"", "3", "", "", ""},
		{"", "", "4", "", "web"},
	}
	// The columns come out in the same order on every export.
	for i := 0; i < 5; i++ {
		checkAttributeCells(t, exportAttributeCells(t, srv), want)
	}
}

// Without an event that holds both, a key with a dot and a nested path
// share the one plain column they had before #384.
func TestExport_CSVDottedKeysWithoutCollision(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{
		exportEventAt(0, map[string]any{"a.b": 1, "label": map[string]any{"com.dokku.app-name": "web"}}),
		exportEventAt(1, map[string]any{"a": map[string]any{"b": 2}}),
	})
	checkAttributeCells(t, exportAttributeCells(t, srv), [][]string{
		{"attributes.a.b", "attributes.label.com.dokku.app-name"},
		{"1", "web"},
		{"2", ""},
	})
}
