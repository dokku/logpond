package segments

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// #417: an import's window may end at most a day after this server's
// clock, whichever way the import gets its window.
func TestReadImportManifest417_FutureWindow(t *testing.T) {
	now := time.Date(2026, 12, 25, 13, 30, 0, 0, time.UTC)
	importClock = func() time.Time { return now }
	t.Cleanup(func() { importClock = time.Now })
	past, far := now.Add(-48*time.Hour), time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		id         string
		start, end time.Time // events
		ws, we     time.Time // window
		width      time.Duration
		ends       string // "" when accepted
	}{
		"in the past":                       {id: "a", start: past, end: past, ws: past, we: past.Add(time.Hour)},
		"a day ahead":                       {id: "a", start: past, end: past, ws: past, we: now.Add(24 * time.Hour)},
		"a second over":                     {id: "a", start: past, end: past, ws: past, we: now.Add(24*time.Hour + time.Second), ends: "2026-12-26T13:30:01Z"},
		"far ahead":                         {id: "a", start: past, end: past, ws: far, we: far.Add(time.Hour), ends: "2099-01-01T01:00:00Z"},
		"in another zone":                   {id: "a", start: past, end: past, ws: past, we: now.Add(24 * time.Hour).In(time.FixedZone("", 14*3600))},
		"one event dated ahead":             {id: "a", start: past, end: far, ws: past, we: past.Add(time.Hour)},
		"from the id":                       {id: "209901010000", start: past, end: past, ends: "2099-01-01T01:00:00Z"},
		"from the id, an event ahead":       {id: "202612231300", start: past, end: far},
		"from the id, within the day":       {id: "202612261200", start: past, end: past, width: time.Hour},
		"from the id, over it by its width": {id: "202612261200", start: past, end: past, width: 2 * time.Hour, ends: "2026-12-26T14:00:00Z"},
		"from the events":                   {id: "a", start: past, end: far, ends: "2099-01-01T00:00:00Z"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "manifest.json")
			if err := WriteManifestFile(Manifest{
				ManifestVersion: 1, SchemaVersion: 1, SegmentID: tc.id, TimeStart: tc.start, TimeEnd: tc.end,
				WindowStart: tc.ws, WindowEnd: tc.we, ParquetFilename: "p", ParquetSHA256: "s",
			}, path); err != nil {
				t.Fatal(err)
			}
			_, err := ReadImportManifest(path, tc.width)
			if tc.ends == "" {
				if err != nil {
					t.Error(err)
				}
				return
			}
			if err == nil {
				t.Fatal("accepted")
			}
			for _, want := range []string{" to " + tc.ends, "2026-12-25T13:30:00Z"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%q does not name %s", err, want)
				}
			}
		})
	}
}
