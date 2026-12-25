package config

import (
	"reflect"
	"testing"
)

// #158: Load records where each retention key the Admin page can also
// set came from.
func TestRetentionSources158(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		env  map[string]string
		want [3]string // max_age, max_size, archive_before_delete
		abd  bool
	}{
		{name: "nothing set", yaml: "port: 8080\n", want: [3]string{"", "", ""}, abd: true},
		{name: "file sets all", yaml: "retention:\n  max_age: 7d\n  max_size: 5GB\n  archive_before_delete: false\n", want: [3]string{"file", "file", "file"}},
		{name: "file sets the default value", yaml: "retention:\n  archive_before_delete: true\n", want: [3]string{"", "", "file"}, abd: true},
		{name: "null key sets nothing", yaml: "retention:\n  archive_before_delete: null\n  max_age: 3d\n", want: [3]string{"file", "", ""}, abd: true},
		{name: "empty key sets nothing", yaml: "retention:\n  archive_before_delete:\n", want: [3]string{"", "", ""}, abd: true},
		{name: "merge key", yaml: "base: &base\n  archive_before_delete: false\nretention:\n  <<: *base\n  max_size: 1GB\n", want: [3]string{"", "file", "file"}},
		{name: "env over file", yaml: "retention:\n  max_age: 7d\n", env: map[string]string{EnvRetentionMaxAge: "14d", EnvRetentionArchiveBeforeDelete: "true"}, want: [3]string{"env", "", "env"}, abd: true},
		{name: "empty env value unsets", yaml: "retention:\n  max_age: 7d\n", env: map[string]string{EnvRetentionMaxAge: ""}, want: [3]string{"", "", ""}, abd: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			c, err := Load(writeConfig(t, tc.yaml))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			got := [3]string{c.Retention.MaxAgeSource, c.Retention.MaxSizeSource, c.Retention.ArchiveBeforeDeleteSource}
			if got != tc.want {
				t.Errorf("sources = %v, want %v", got, tc.want)
			}
			if c.Retention.ArchiveBeforeDelete != tc.abd {
				t.Errorf("archive_before_delete = %v, want %v", c.Retention.ArchiveBeforeDelete, tc.abd)
			}
		})
	}
}

func TestRetentionSources158_NoFile(t *testing.T) {
	t.Setenv(EnvRetentionMaxSize, "2GB")
	c, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Retention.MaxSizeSource != RetentionFromEnvVar || c.Retention.MaxAgeSource != "" || c.Retention.ArchiveBeforeDeleteSource != "" {
		t.Errorf("sources = %+v", c.Retention)
	}
}

// The source fields have no YAML name, so a reload never reports or
// refuses them.
func TestRetentionSources158_NotInReloadDiff(t *testing.T) {
	a, b := Defaults(), Defaults()
	b.Retention.MaxAgeSource = RetentionFromFile
	b.Retention.ArchiveBeforeDeleteSource = RetentionFromEnvVar
	if viol := a.Reloadable(b); len(viol) != 0 {
		t.Errorf("Reloadable = %v, want none", viol)
	}
	for _, name := range []string{"MaxAgeSource", "MaxSizeSource", "ArchiveBeforeDeleteSource"} {
		f, ok := reflect.TypeOf(Retention{}).FieldByName(name)
		if !ok || f.Tag.Get("yaml") != "-" {
			t.Errorf("%s: yaml tag = %q, want -", name, f.Tag.Get("yaml"))
		}
	}
}
