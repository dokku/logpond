package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/segments"
)

// #417: a time with an offset can leave the years the catalog reads back
// once it is in UTC. Each of the manifest's four times is refused then,
// by its name, and one at the edge is not.
func TestImport417_TimesOutOfRange(t *testing.T) {
	parquet := parquetBytes("payload")
	ahead, behind := time.FixedZone("", (23*60+59)*60), time.FixedZone("", -(23*60+59)*60)
	early, late := time.Date(0, 1, 1, 0, 0, 0, 0, ahead), time.Date(9999, 12, 31, 23, 59, 59, 0, behind)
	past := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		set  func(m *segments.Manifest)
		want string // "" when accepted
	}{
		"time_start":       {func(m *segments.Manifest) { m.TimeStart = early }, "manifest time_start 0000-01-01T00:00:00+23:59 is, in UTC, -0001-12-31T00:01:00Z"},
		"time_end":         {func(m *segments.Manifest) { m.TimeEnd = late }, "manifest time_end 9999-12-31T23:59:59-23:59 is, in UTC, 10000-01-01T23:58:59Z"},
		"window_start":     {func(m *segments.Manifest) { m.WindowStart = early }, "manifest window_start 0000-01-01"},
		"window_end":       {func(m *segments.Manifest) { m.WindowEnd = late }, "manifest window_end 9999-12-31"},
		"time_start late":  {func(m *segments.Manifest) { m.TimeStart = late }, "manifest time_start 9999-12-31"},
		"time_end early":   {func(m *segments.Manifest) { m.TimeEnd = early }, "manifest time_end 0000-01-01"},
		"at the two edges": {func(m *segments.Manifest) { m.TimeStart, m.TimeEnd = early.Add(24*time.Hour), late.Add(-24*time.Hour) }, ""},
	} {
		m := sampleManifest("one", parquet, past)
		m.WindowStart, m.WindowEnd = past, past.Add(time.Hour)
		tc.set(&m)
		t.Run("endpoint, "+name, func(t *testing.T) {
			srv, cat, _ := newImportServer(t)
			rr := postImport410(t, srv, m, parquet)
			if tc.want == "" && rr.Code != http.StatusCreated || tc.want != "" && (rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), tc.want)) {
				t.Errorf("%d %s", rr.Code, rr.Body)
			}
			if _, err := cat.ListSegments(context.Background()); err != nil {
				t.Error(err)
			}
		})
		t.Run("watched directory, "+name, func(t *testing.T) {
			_, cat, dataDir := newImportServer(t)
			drop410(t, dataDir, "one", m, parquet)
			if err := watcher410(cat, dataDir).Sweep(context.Background()); err != nil {
				t.Fatal(err)
			}
			segs, err := cat.ListSegments(context.Background())
			if err != nil || (len(segs) == 1) != (tc.want == "") {
				t.Errorf("%d rows, %v", len(segs), err)
			}
			if reason := tree410(t, dataDir)["import/failed/one/error.txt"]; !strings.Contains(reason, tc.want) {
				t.Errorf("error.txt %q", reason)
			}
		})
	}
}
