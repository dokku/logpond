package alerts

import (
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// #224: an alert's saved query reaches keys holding dots; the existence
// forms that matched every event are now invalid.
func TestBuildRequest224_QuotedPaths(t *testing.T) {
	from := time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)
	for _, body := range []string{
		`{"q":"@label.\"com.dokku.process-type\":web"}`,
		`{"filter":{"field":"attributes.label.\"com.dokku.process-type\"","op":"eq","value":"web"}}`,
	} {
		req, err := BuildRequest(body, from, from.Add(time.Hour), 24*time.Hour)
		if err != nil {
			t.Fatalf("%s: %v", body, err)
		}
		var field string
		switch n := req.Filter.(type) {
		case query.Group:
			field = n.Children[0].(query.Leaf).Field
		case query.Leaf:
			field = n.Field
		}
		if field != `attributes.label."com.dokku.process-type"` {
			t.Errorf("%s: field = %q", body, field)
		}
	}
	if _, err := BuildRequest(`{"q":"@a.*"}`, from, from.Add(time.Hour), 24*time.Hour); err == nil || !strings.Contains(err.Error(), "invalid query") {
		t.Errorf("@a.*: err = %v, want invalid query", err)
	}
}
