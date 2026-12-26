package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// #417: the endpoint and the watched directory refuse an import whose
// window ends in the future, naming the dates, and take one within the
// allowance.
func TestImport417_FutureWindow(t *testing.T) {
	parquet := parquetBytes("payload")
	hour := time.Now().UTC().Truncate(time.Hour)
	for name, tc := range map[string]struct {
		start time.Time
		ok    bool
	}{
		"within a day": {hour.Add(20 * time.Hour), true},
		"far ahead":    {time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC), false},
	} {
		m := sampleManifest("one", parquet, tc.start)
		m.WindowStart, m.WindowEnd = tc.start, tc.start.Add(time.Hour)
		end := m.WindowEnd.Format(time.RFC3339)

		t.Run("endpoint, "+name, func(t *testing.T) {
			srv, cat, dataDir := newImportServer(t)
			rr := postImport410(t, srv, m, parquet)
			if tc.ok {
				if rr.Code != http.StatusCreated {
					t.Fatalf("%d %s", rr.Code, rr.Body)
				}
				return
			}
			if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "manifest_invalid") || !strings.Contains(rr.Body.String(), end) {
				t.Errorf("%d %s", rr.Code, rr.Body)
			}
			if segs, err := cat.ListSegments(context.Background()); err != nil || len(segs) != 0 || len(tree410(t, dataDir)) != 0 {
				t.Errorf("%d rows, %v, files %v", len(segs), err, tree410(t, dataDir))
			}
		})
		t.Run("watched directory, "+name, func(t *testing.T) {
			_, cat, dataDir := newImportServer(t)
			drop410(t, dataDir, "one", m, parquet)
			if err := watcher410(cat, dataDir).Sweep(context.Background()); err != nil {
				t.Fatal(err)
			}
			_, err := cat.GetSegment(context.Background(), "one")
			if (err == nil) != tc.ok {
				t.Errorf("registered %v", err == nil)
			}
			if reason := tree410(t, dataDir)["import/failed/one/error.txt"]; !tc.ok && !strings.Contains(reason, end) {
				t.Errorf("error.txt %q", reason)
			}
		})
	}
}
