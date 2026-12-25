package extraction

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestAuditDetails_NormalChangeKeepsLists(t *testing.T) {
	d := auditDetails(Change{Source: "dokku", Action: "save", Revision: 3,
		Before: map[string][]string{"service": {"app"}},
		After:  map[string][]string{"service": {"svc", "app"}, "host": {}}})
	want := map[string]any{
		"revision": 3,
		"before":   map[string]any{"extract.service": []string{"app"}},
		"after":    map[string]any{"extract.service": []string{"svc", "app"}, "extract.host": []string{}},
	}
	if !reflect.DeepEqual(d, want) {
		t.Fatalf("details = %#v", d)
	}
	d = auditDetails(Change{Source: "dokku", Action: "restore", Revision: 4, RestoredFrom: 2,
		Before: map[string][]string{}, After: map[string][]string{"host": {"h"}}})
	if d["restored_from"] != 2 || d["truncated"] != nil {
		t.Fatalf("restore details = %#v", d)
	}
}

// The largest change the limits allow is recorded as path counts under
// the same keys, well inside the audit log's 8 KiB cap.
func TestAuditDetails_WorstCaseKeepsFieldNames(t *testing.T) {
	side := func(prefix string) map[string][]string {
		out := map[string][]string{}
		for _, f := range Fields {
			for i := 0; i < MaxPaths; i++ {
				// 4-byte characters, MaxPathLen of them.
				p := prefix + string(rune('a'+i)) + strings.Repeat("\U0001F600", MaxPathLen-2)
				out[f] = append(out[f], p)
			}
		}
		if errs := Validate(out); len(errs) != 0 {
			t.Fatalf("the worst case doesn't validate: %+v", errs[0])
		}
		return out
	}
	d := auditDetails(Change{Source: "dokku", Action: "save", Revision: 7, Before: side("b"), After: side("a")})
	b, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) > auditMaxBytes {
		t.Fatalf("details are %d bytes", len(b))
	}
	if d["truncated"] != true || d["revision"] != 7 {
		t.Fatalf("details = %s", b)
	}
	for _, sideName := range []string{"before", "after"} {
		m := d[sideName].(map[string]any)
		for _, f := range Fields {
			got, ok := m["extract."+f].(map[string]any)
			if !ok || got["paths"] != MaxPaths {
				t.Fatalf("%s extract.%s = %#v", sideName, f, m["extract."+f])
			}
		}
	}
}
