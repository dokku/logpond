package segments

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// #435: 0001-01-01T00:00:00Z is an event's time like any other. Only a
// manifest without a bound is missing one.
func TestReadManifestFile435_TimeBounds(t *testing.T) {
	const unset, near = `"0001-01-01T00:00:00Z"`, `"2026-05-12T10:15:00Z"`
	for name, c := range map[string]struct {
		times string
		ok    bool
	}{
		"start unset": {`"time_start":` + unset + `,"time_end":` + near, true},
		"both unset":  {`"time_start":` + unset + `,"time_end":` + unset, true},
		"no start":    {`"time_end":` + near, false},
		"no end":      {`"time_start":` + near, false},
		"null end":    {`"time_start":` + near + `,"time_end":null`, false},
	} {
		path := filepath.Join(t.TempDir(), "manifest.json")
		if err := os.WriteFile(path, []byte(`{"manifest_version":1,"segment_id":"202605121000","parquet_sha256":"h","parquet_filename":"f.parquet",`+c.times+`}`), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := ReadManifestFile(path)
		if c.ok && err != nil || !c.ok && (err == nil || !strings.Contains(err.Error(), "missing time bounds")) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
