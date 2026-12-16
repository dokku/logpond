package query

import (
	"strings"
	"sync"

	"github.com/dokku/logpond/internal/ingest"
)

// Search is a free-text term prepared once for matching many events, as
// a live tail subscription does (#315): MatchSearch's answers, with the
// term's setup paid once rather than for every event and field.
//
// A Search is not changed by Match except for its ASCII term's KMP
// table, built once behind a sync.Once the first time the byte scan
// gives up, so it is safe for concurrent use.
type Search struct {
	term  string
	ascii *asciiTerm
	// A non-ASCII term's lowered runes and KMP table.
	pat  []rune
	fail []int32
	// lazy is an ASCII term's KMP table, for when the byte scan gives
	// up; nil for a term the byte scan always answers.
	lazy *lazyKMP
}

// lazyKMP is a KMP table built the first time it is needed.
type lazyKMP struct {
	once sync.Once
	pat  []rune
	fail []int32
}

// PrepareSearch prepares search for Match. An empty or blank search
// matches every event.
func PrepareSearch(search string) *Search {
	q := &Search{term: strings.TrimSpace(search)}
	switch {
	case q.term == "":
	case isASCII(q.term):
		t := newASCIITerm(q.term)
		q.ascii = &t
		if t.hasLetter {
			q.lazy = &lazyKMP{}
		}
	default:
		q.pat = lowerRunes(nil, q.term)
		q.fail = kmpTable(nil, q.pat)
	}
	return q
}

// Match reports whether ev's message or raw holds the term, ignoring
// case, as MatchSearch does.
func (q *Search) Match(ev ingest.Event) bool {
	if q.term == "" {
		return true
	}
	return q.in(ev.Message) || q.in(ev.Raw)
}

func (q *Search) in(s string) bool {
	if q.ascii == nil {
		return kmpFold(s, q.pat, q.fail)
	}
	found, from := q.ascii.scan(s)
	if from < 0 {
		return found
	}
	// Only a term with a letter gives up the byte scan.
	k := q.lazy
	k.once.Do(func() {
		k.pat = lowerRunes(nil, q.term)
		k.fail = kmpTable(nil, k.pat)
	})
	return kmpFold(s[from:], k.pat, k.fail)
}
