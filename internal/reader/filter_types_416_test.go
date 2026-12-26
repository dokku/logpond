package reader_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/reader"
)

// `logpond read` names the field of a wrong type rather than showing
// DuckDB's error (#416).
func TestRead_FilterTypes416(t *testing.T) {
	f := newFixture(t)
	for q, bad := range map[string]bool{"service:>5": true, "level:<=2": true, `service:>"5"`: false, "service:5": false} {
		r, err := reader.Open(context.Background(), reader.Options{Paths: []string{f.paths[13]}, Query: q})
		if err == nil {
			_ = r.Close()
		}
		var qe *reader.QueryError
		if errors.As(err, &qe) != bad || (err != nil) != bad || (bad && !strings.Contains(err.Error(), "takes a quoted value")) {
			t.Errorf("%s: err = %v, want a query error: %v", q, err, bad)
		}
	}
}
