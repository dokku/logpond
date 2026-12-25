package reader_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/reader"
)

// A timestamp value DuckDB can't read is a query error, not a read
// failure with the SQL in it (#406).
func TestRead_BadTimestampFilter(t *testing.T) {
	f := newFixture(t)
	for q, bad := range map[string]bool{
		"timestamp:>junk": true, "timestamp:>5": true, "timestamp:2026*": true, "timestamp:2026-05-12": true,
		"timestamp:>2026-05-12": false, `timestamp:>"2026-05-12T14:00:00Z"`: false,
	} {
		r, err := reader.Open(context.Background(), reader.Options{Paths: []string{f.paths[13]}, Query: q})
		if err == nil {
			_ = r.Close()
		}
		var qe *reader.QueryError
		if errors.As(err, &qe) != bad || (err != nil) != bad {
			t.Errorf("%s: err = %v, want a query error: %v", q, err, bad)
		}
		if err != nil && strings.Contains(err.Error(), "SELECT") {
			t.Errorf("%s: SQL in %v", q, err)
		}
	}
}
