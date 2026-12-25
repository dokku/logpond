package extraction

import (
	"reflect"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	long := strings.Repeat("a", MaxPathLen)
	many := make([]string, MaxPaths+1)
	for i := range many {
		many[i] = "p" + string(rune('a'+i))
	}
	cases := []struct {
		name   string
		fields map[string][]string
		want   []FieldError // Message is matched as a substring
	}{
		{"nil", nil, nil},
		{"empty list", map[string][]string{"service": {}}, nil},
		{"good", map[string][]string{"service": {"app", `label."com.dokku.app-name"`, "items.0.name"}}, nil},
		{"at the length limit", map[string][]string{"host": {long}}, nil},
		{"runes not bytes", map[string][]string{"host": {strings.Repeat("é", MaxPathLen)}}, nil},
		{"too long", map[string][]string{"host": {long + "a"}}, []FieldError{{"host", 0, "257 characters long; the limit is 256"}}},
		{"at the path limit", map[string][]string{"level": many[:MaxPaths]}, nil},
		{"too many", map[string][]string{"level": many}, []FieldError{{"level", -1, "at most 16 paths; this one has 17"}}},
		{"unknown field", map[string][]string{"severity": {"a"}}, []FieldError{{"severity", -1, `"severity" is not a field`}}},
		{"empty path", map[string][]string{"message": {""}}, []FieldError{{"message", 0, "Empty path"}}},
		{"bad syntax", map[string][]string{"message": {"a..b"}}, []FieldError{{"message", 0, "Empty segment at byte 3"}}},
		{"unterminated quote", map[string][]string{"message": {"ok", `a."b`}}, []FieldError{{"message", 1, "Unterminated quoted segment"}}},
		{"duplicate", map[string][]string{"service": {"app", "svc", "app"}}, []FieldError{{"service", 2, "already in service (path 1)"}}},
		{"duplicate by quoting", map[string][]string{"service": {"a.b", `"a".b`}}, []FieldError{{"service", 1, "already in service (path 1)"}}},
		{"index and key differ", map[string][]string{"service": {"items.0", `items."0"`}}, nil},
		// Paths the config's parser takes and the query grammar refuses.
		{"config-only paths", map[string][]string{"service": {`labels.""`, "a[0]", "*", `labels.""`}}, []FieldError{{"service", 3, "already in service (path 1)"}}},
		{"same path in two fields", map[string][]string{"service": {"name"}, "host": {"name"}}, nil},
		{"order", map[string][]string{"host": {""}, "timestamp": {""}, "zzz": nil, "aaa": nil},
			[]FieldError{{"aaa", -1, "not a field"}, {"zzz", -1, "not a field"}, {"timestamp", 0, "Empty path"}, {"host", 0, "Empty path"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Validate(c.fields)
			if len(got) != len(c.want) {
				t.Fatalf("errors = %+v, want %d", got, len(c.want))
			}
			for i, w := range c.want {
				if got[i].Field != w.Field || got[i].Index != w.Index || !strings.Contains(got[i].Message, w.Message) {
					t.Errorf("error %d = %+v, want %+v", i, got[i], w)
				}
			}
		})
	}
}

func TestEffective_Order(t *testing.T) {
	ui := map[string][]string{"service": {"ui.svc"}, "host": {"ui.host"}, "level": {}}
	configured := Base{Source: "s", Config: map[string][]string{"service": {"cfg.svc"}, "message": {}}, ConfigOrigin: "file"}
	paths, origins := configured.Effective(ui)
	wantOrigins := map[string]string{"timestamp": OriginNone, "level": OriginUI, "message": OriginConfig, "service": OriginConfig, "host": OriginUI}
	if !reflect.DeepEqual(origins, wantOrigins) {
		t.Fatalf("origins = %v, want %v", origins, wantOrigins)
	}
	wantSpec := map[string][]string{"level": {}, "message": {}, "service": {"cfg.svc"}, "host": {"ui.host"}}
	if got := Spec(paths); !reflect.DeepEqual(got, wantSpec) {
		t.Fatalf("spec = %v, want %v", got, wantSpec)
	}

	builtin := Base{Source: "default", Defaults: map[string][]string{"service": {"service", "app"}, "host": {"host"}}}
	paths, origins = builtin.Effective(map[string][]string{"service": {"svc"}})
	if origins["service"] != OriginUI || origins["host"] != OriginDefault || origins["level"] != OriginNone {
		t.Fatalf("builtin origins = %v", origins)
	}
	if got := Spec(paths); !reflect.DeepEqual(got, map[string][]string{"service": {"svc"}, "host": {"host"}}) {
		t.Fatalf("builtin spec = %v", got)
	}
}

// A stored path that no longer validates is left out of the spec, and
// the paths after it keep their stored position.
func TestEffective_SkipsInvalidStoredPaths(t *testing.T) {
	b := Base{Source: "s"}
	paths, _ := b.Effective(map[string][]string{"service": {"one", "bad..path", "three"}})
	want := []EffPath{{Path: "one", Stored: 0}, {Path: "three", Stored: 2}}
	if !reflect.DeepEqual(paths["service"], want) {
		t.Fatalf("paths = %+v, want %+v", paths["service"], want)
	}
}
