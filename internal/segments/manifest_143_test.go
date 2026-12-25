package segments

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// #143: manifest version 2 carries row schema version 2. Both manifest
// versions are accepted, and schema_version is now checked.
func TestManifest_Versions(t *testing.T) {
	base := Manifest{SegmentID: "x", ParquetSHA256: "h", ParquetFilename: "f.parquet",
		TimeStart: time.Now(), TimeEnd: time.Now().Add(time.Hour)}
	with := func(mv, sv int) Manifest {
		m := base
		m.ManifestVersion, m.SchemaVersion = mv, sv
		return m
	}
	bodies := with(2, 2)
	bodies.BodiesFilename, bodies.BodiesSHA256, bodies.BodiesSize = "f.bodies", "b", 10
	for _, c := range []struct {
		name string
		m    Manifest
		want string // "" accepts
	}{
		{"version 1", with(1, 1), ""},
		{"version 1 without schema_version", with(1, 0), ""},
		{"version 2", with(2, 2), ""},
		{"manifest 2 with schema 1", with(2, 1), ""},
		{"manifest 3", with(3, 2), "unsupported manifest_version 3"},
		{"manifest 0", with(0, 1), "unsupported manifest_version 0"},
		{"schema 2 in manifest 1", with(1, 2), "cannot carry schema_version 2"},
		{"schema 3", with(2, 3), "unsupported schema_version 3"},
		{"bodies file", bodies, "bodies file"},
	} {
		err := c.m.Validate()
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: %v", c.name, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s: error %v, want %q", c.name, err, c.want)
		}
	}
	if ManifestVersionFor(1) != 1 || ManifestVersionFor(2) != 2 || with(1, 0).Schema() != 1 || with(2, 2).Schema() != 2 {
		t.Error("version helpers")
	}
	// A manifest without a bodies file encodes none of its fields.
	buf, err := with(2, 2).Encode()
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(buf, &fields); err != nil {
		t.Fatal(err)
	}
	for k := range fields {
		if strings.HasPrefix(k, "bodies_") {
			t.Errorf("manifest encodes %s", k)
		}
	}
}
