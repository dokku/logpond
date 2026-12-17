package audit

import (
	"database/sql/driver"
	"sync"

	"modernc.org/sqlite"

	"github.com/dokku/logpond/internal/query"
)

// termFunc is the SQLite function an audit query's free-text term calls
// (#321): termFunc(term, wildcard, text) is 1 when the term (a wildcard
// word when wildcard is 1) matches text, as the log search and live
// tail match it, with Unicode's simple case folding.
const termFunc = "logpond_term"

// maxCachedTerms bounds termCache; past it the cache starts again
// empty.
const maxCachedTerms = 256

type termKey struct {
	text     string
	wildcard bool
}

var (
	termMu    sync.Mutex
	termCache = map[termKey]func(string) bool{}
)

// termMatcher returns the term's prepared matcher, from the cache when
// the same term ran before, as every row of one query does.
func termMatcher(t query.SearchTerm) func(string) bool {
	k := termKey{t.Text, t.Wildcard}
	termMu.Lock()
	defer termMu.Unlock()
	if m, ok := termCache[k]; ok {
		return m
	}
	if len(termCache) >= maxCachedTerms {
		clear(termCache)
	}
	m := query.TermMatcher(t)
	termCache[k] = m
	return m
}

func sqlText(v driver.Value) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	}
	return ""
}

// modernc's registration is process-wide and applies to connections
// opened after it, so it runs before any database is opened.
func init() {
	sqlite.MustRegisterDeterministicScalarFunction(termFunc, 3, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		wild, _ := args[1].(int64)
		m := termMatcher(query.SearchTerm{Text: sqlText(args[0]), Wildcard: wild == 1})
		if m(sqlText(args[2])) {
			return int64(1), nil
		}
		return int64(0), nil
	})
}
