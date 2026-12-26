package ui

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// #417: the Admin form refuses an import whose window ends in the
// future, naming the dates, and takes one within the allowance.
func TestAdminImport417_FutureWindow(t *testing.T) {
	parquet := parquettest.Bytes("payload")
	hour := time.Now().UTC().Truncate(time.Hour)
	for name, tc := range map[string]struct {
		start time.Time
		ok    bool
	}{
		"within a day": {hour.Add(20 * time.Hour), true},
		"far ahead":    {time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC), false},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRH156(t, 0)
			buf, err := segments.Manifest{
				ManifestVersion: 1, SchemaVersion: 1, SegmentID: "one", TimeStart: tc.start, TimeEnd: tc.start.Add(time.Hour),
				WindowStart: tc.start, WindowEnd: tc.start.Add(time.Hour), RowCount: 1, SizeBytes: int64(len(parquet)),
				ParquetFilename: "segment.parquet", ParquetSHA256: hash411(parquet),
			}.Encode()
			if err != nil {
				t.Fatal(err)
			}
			rr := upload411(e.h, "/ui/admin/import", parquet, buf)
			_, err = e.cat.GetSegment(context.Background(), "one")
			if rr.Code != http.StatusOK || (err == nil) != tc.ok {
				t.Errorf("%d, registered %v: %s", rr.Code, err == nil, rr.Body)
			}
			if !tc.ok && !strings.Contains(rr.Body.String(), "2099-01-01T01:00:00Z") {
				t.Errorf("the dates are missing: %s", rr.Body)
			}
		})
	}
}
