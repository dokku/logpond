package ui

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// #417: the Admin form refuses a manifest time that leaves the years the
// catalog reads back once it is in UTC.
func TestAdminImport417_TimesOutOfRange(t *testing.T) {
	parquet := parquettest.Bytes("payload")
	early := time.Date(0, 1, 1, 0, 0, 0, 0, time.FixedZone("", (23*60+59)*60))
	late := time.Date(9999, 12, 31, 23, 59, 59, 0, time.FixedZone("", -(23*60+59)*60))
	past := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	for field, set := range map[string]func(m *segments.Manifest){
		"time_start":   func(m *segments.Manifest) { m.TimeStart = early },
		"time_end":     func(m *segments.Manifest) { m.TimeEnd = late },
		"window_start": func(m *segments.Manifest) { m.WindowStart = early },
		"window_end":   func(m *segments.Manifest) { m.WindowEnd = late },
	} {
		t.Run(field, func(t *testing.T) {
			e := newRH156(t, 0)
			m := segments.Manifest{
				ManifestVersion: 1, SchemaVersion: 1, SegmentID: "one", TimeStart: past, TimeEnd: past.Add(time.Hour),
				WindowStart: past, WindowEnd: past.Add(time.Hour), RowCount: 1, SizeBytes: int64(len(parquet)),
				ParquetFilename: "segment.parquet", ParquetSHA256: hash411(parquet),
			}
			set(&m)
			buf, err := m.Encode()
			if err != nil {
				t.Fatal(err)
			}
			html := upload411(e.h, "/ui/admin/import", parquet, buf).Body.String()
			segs, err := e.cat.ListSegments(context.Background())
			if err != nil || len(segs) != 0 || !strings.Contains(html, "manifest "+field+" ") {
				t.Errorf("%d rows, %v: %s", len(segs), err, html)
			}
		})
	}
}
