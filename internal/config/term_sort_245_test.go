package config

import (
	"strings"
	"testing"
)

// query.max_term_sort_range defaults to 24h, accepts 0 for no cap and
// refuses an empty, negative or unparsable value (#245).
func TestQuery_MaxTermSortRange(t *testing.T) {
	if got := Defaults().Query.MaxTermSortRange; got != "24h" {
		t.Fatalf("default %q, want 24h", got)
	}
	for v, ok := range map[string]bool{"24h": true, "7d": true, "0": true, "": false, "  ": false, "-1h": false, "soon": false} {
		c := Defaults()
		c.Query.MaxTermSortRange = v
		err := c.Validate()
		if bad := err != nil && strings.Contains(err.Error(), "query.max_term_sort_range"); bad == ok {
			t.Errorf("%q: %v", v, err)
		}
	}
}
