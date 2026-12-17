package alerts

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// An alert saved before #321 whose free text holds a word that is now
// an over-limit wildcard keeps evaluating: the word is its literal text,
// in q and in the raw search, as the executor runs it (#321).
func TestBuildRequest_StoredOverLimitWildcard(t *testing.T) {
	word := strings.Repeat("?", 400)
	from := time.Date(2026, 5, 12, 11, 0, 0, 0, time.UTC)
	for _, body := range []map[string]string{
		{"q": "service:api " + word},
		{"q": "level:error OR " + word},
		{"search": word},
	} {
		raw, _ := json.Marshal(body)
		req, err := BuildRequest(string(raw), from, from.Add(time.Hour), 24*time.Hour)
		if err != nil {
			t.Errorf("%s: %v", raw, err)
			continue
		}
		if query.ValidSearchText(req.Search) != nil {
			t.Errorf("%s: search %q", raw, req.Search)
		}
	}
}
