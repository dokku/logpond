package query

import (
	"sync"

	"github.com/dokku/logpond/internal/ingest"
)

// Search is a free-text search prepared once for matching many events,
// as a live tail subscription does (#315): MatchSearch's answers, with
// each term's setup paid once rather than for every event and field.
//
// A Search is not changed by Match except for an ASCII term's KMP
// table, built once behind a sync.Once the first time the byte scan
// gives up, so it is safe for concurrent use.
type Search struct {
	terms []searchTerm
}

// searchTerm is one prepared term (#321): a plain term, or a wildcard
// term's automaton.
type searchTerm struct {
	term  string
	ascii *asciiTerm
	// fold is the class scan (#316): for a non-ASCII term, and for an
	// ASCII term with an i or a k on a text holding İ or the Kelvin sign.
	fold *foldTerm
	// lazy is the KMP table of an ASCII term with a letter and no i or
	// k, for when the byte scan gives up; nil for a term the byte scan
	// always answers.
	lazy *lazyKMP
	// wild is a wildcard term's automaton; the fields above are unused.
	wild *wildMatcher
	// straddles is termStraddles of the term.
	straddles bool
}

// inRest reports whether the term is in the rest of ev's line: in rest
// before the place its message was taken from or after it, not across
// the two (#394), as SQL reads a stored row (searchSplitSQL).
func (t *searchTerm) inRest(ev *ingest.Event) bool {
	if !t.in(ev.Rest) {
		return false
	}
	at := int(ev.MessageAt)
	if !t.straddles || at <= 0 || at >= len(ev.Rest) {
		return true
	}
	return t.in(ev.Rest[:at]) || t.in(ev.Rest[at:])
}

// lazyKMP is a KMP table built the first time it is needed.
type lazyKMP struct {
	once sync.Once
	pat  []rune
	fail []int32
}

// PrepareSearch prepares search for Match. A search with no terms
// (SearchTerms) matches every event.
func PrepareSearch(search string) *Search {
	terms := SearchTerms(search)
	q := &Search{terms: make([]searchTerm, len(terms))}
	for i, t := range terms {
		q.terms[i] = *prepareSearchTerm(t)
	}
	return q
}

// prepareSearchTerm prepares a term. A wildcard word CheckWildcard
// refuses, which ValidateSearch keeps out but a stored search may still
// hold, is matched as the literal text of its word, as SQL matches it.
func prepareSearchTerm(t SearchTerm) *searchTerm {
	p := prepareSearchTermOf(t)
	p.straddles = termStraddles(t)
	return p
}

func prepareSearchTermOf(t SearchTerm) *searchTerm {
	if !t.Wildcard {
		return prepareTerm(t.Text)
	}
	if CheckWildcard(t.Text) != nil {
		return prepareTerm(unescapeWord(t.Text))
	}
	return &searchTerm{term: t.Text, wild: newWildMatcher(parseWildcard(t.Text))}
}

// prepareTerm prepares one non-empty plain term.
func prepareTerm(term string) *searchTerm {
	t := &searchTerm{term: term}
	if isASCII(term) {
		a := newASCIITerm(term)
		t.ascii = &a
		if !a.hasIK {
			if a.hasLetter {
				t.lazy = &lazyKMP{}
			}
			return t
		}
	}
	pat := lowerRunes(nil, term)
	t.fold = newFoldTerm(term, pat, kmpTable(nil, pat))
	return t
}

// Empty reports whether the search has no terms, so it matches every
// event.
func (q *Search) Empty() bool { return len(q.terms) == 0 }

// Match reports whether every term is in ev's message or rest, ignoring
// case, as MatchSearch does. It stops at the first term in neither.
func (q *Search) Match(ev ingest.Event) bool {
	for i := range q.terms {
		t := &q.terms[i]
		if !t.in(ev.Message) && !t.inRest(&ev) {
			return false
		}
	}
	return true
}

func (t *searchTerm) in(s string) bool {
	if t.wild != nil {
		return t.wild.in(s)
	}
	if t.ascii == nil || t.fold != nil && t.ascii.needsRunes(s) {
		return t.fold.in(s)
	}
	found, from := t.ascii.scan(s)
	if from < 0 {
		return found
	}
	if t.fold != nil {
		return kmpFold(s[from:], t.fold.pat, t.fold.fail)
	}
	// Only a term with a letter gives up the byte scan.
	k := t.lazy
	k.once.Do(func() {
		k.pat = lowerRunes(nil, t.term)
		k.fail = kmpTable(nil, k.pat)
	})
	return kmpFold(s[from:], k.pat, k.fail)
}

// preparedSearch is a search leaf prepared by PrepareSearchLeaves.
type preparedSearch struct{ q *Search }

func (preparedSearch) isNode() {}

// PrepareSearchLeaves returns n with each search leaf prepared once
// (PrepareSearch), for a live tail subscription to match many events
// with MatchWith (#321). The result is for matching only, not for
// compiling or encoding; promoted fields are still read per call.
func PrepareSearchLeaves(n Node) Node {
	switch x := n.(type) {
	case Group:
		out := Group{Op: x.Op, Not: x.Not, Children: make([]Node, len(x.Children))}
		for i, c := range x.Children {
			out.Children[i] = PrepareSearchLeaves(c)
		}
		return out
	case Leaf:
		if x.Op == OpSearch {
			s, _ := x.Value.(string)
			return preparedSearch{q: PrepareSearch(s)}
		}
	}
	return n
}

// TermMatcher returns a function reporting whether t is in a string,
// ignoring case, as the live tail matches it: for the audit log's
// wildcard terms (#321).
func TermMatcher(t SearchTerm) func(string) bool {
	return prepareSearchTerm(t).in
}
