package duckdb

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

// The ingest journal (#166) keeps attributes as ingest.EncodeAttributes
// writes them; it must give the bytes this package stores.
func TestEncodeAttributes_MatchesIngest(t *testing.T) {
	cases := []map[string]any{
		nil,
		{},
		{"a": json.Number("1e+21"), "b": "<x>&", "c": []any{true, nil, map[string]any{"d": 2.5}}},
		{"nan": math.NaN()},
	}
	for _, c := range cases {
		if got, want := ingest.EncodeAttributes(c), encodeAttributes(c); got != want {
			t.Errorf("ingest %s, duckdb %s", got, want)
		}
	}
}
