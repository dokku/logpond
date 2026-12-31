package query

import (
	"fmt"

	"github.com/dokku/logpond/internal/promote"
)

// SetPromoted gives the executor the promoted attribute fields (PRD
// §7.2). Each query reads the list current when it starts. Without a
// set every attribute field reads the attributes JSON.
func (e *Executor) SetPromoted(s *promote.Set) {
	e.promotedMu.Lock()
	e.promoted = s
	e.promotedMu.Unlock()
}

func (e *Executor) promotedSnapshot() promote.Snapshot {
	e.promotedMu.Lock()
	s := e.promoted
	e.promotedMu.Unlock()
	return s.Snapshot()
}

// segmentWhere is a query's WHERE clause before it meets a segment. A
// filter on a promoted field compiles differently on segments that
// store the field's column and on segments that don't, so it compiles
// once per segment. Free text and a filter on raw read the segment's
// line column, raw or rest (#143), so they compile once per row schema
// version. Otherwise one compilation serves every segment.
type segmentWhere struct {
	head     []Compiled
	filter   Node
	promoted promote.Snapshot
	// text is the request's free-text search; search is set when it
	// has a term, which reads message and the line column (#173).
	text   string
	search bool
	// static holds the clause per row schema version (index version-1)
	// when the filter names no promoted field.
	// A version 2 segment has two: one for rows Logpond wrote and has
	// had since, and one for any other (staticSlot).
	static [SchemaV2 + 1]*Compiled
}

// staticSlot is the index of layout's clause in segmentWhere.static.
func staticSlot(layout Layout) int {
	switch {
	case layout.SchemaVersion() < SchemaV2:
		return 0
	case layout.ownLengths():
		return 1
	}
	return 2
}

// newSegmentWhere compiles filter between head and the free-text
// search text. A filter that does not compile returns the error
// wrapped in ErrInvalidFilter.
func newSegmentWhere(filter Node, promoted promote.Snapshot, head []Compiled, text string) (*segmentWhere, error) {
	w := &segmentWhere{head: head, filter: filter, text: text, promoted: promoted}
	w.search = len(SearchTerms(text)) > 0
	c, err := w.compile(nil)
	if err != nil {
		return nil, err
	}
	if referencesPromoted(filter, promoted) {
		return w, nil
	}
	w.static = [SchemaV2 + 1]*Compiled{&c, &c, &c}
	if w.search || readsLine(filter) {
		for _, l := range []Layout{openLayout, Layout(nil).WithSchema(SchemaV2)} {
			c2, err := w.compile(l)
			if err != nil {
				return nil, err
			}
			w.static[staticSlot(l)] = &c2
			if rawRange(filter) {
				// A range on raw compiles by the file's footer
				// (Layout.splitFrom), so once per version 2 segment.
				w.static[staticSlot(l)] = nil
			}
		}
	}
	return w, nil
}

func (w *segmentWhere) compile(layout Layout) (Compiled, error) {
	var filterC Compiled
	if w.filter != nil {
		c, err := CompileWith(w.filter, w.promoted, layout)
		if err != nil {
			return Compiled{}, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
		}
		filterC = c
	}
	parts := append(append([]Compiled{}, w.head...), filterC)
	if w.search {
		parts = append(parts, CompileSearchFor(w.text, layout))
	}
	return CombineAnd(parts...), nil
}

// window is the clause's head alone: the time range.
func (w *segmentWhere) window() Compiled { return CombineAnd(w.head...) }

// forLayout returns the clause for a segment with the given layout.
func (w *segmentWhere) forLayout(layout Layout) (Compiled, error) {
	if c := w.static[staticSlot(layout)]; c != nil {
		return *c, nil
	}
	return w.compile(layout)
}

// readsLine reports whether n holds a leaf that reads the segment's
// line column: a free-text search leaf or a filter on raw.
func readsLine(n Node) bool {
	switch x := n.(type) {
	case Group:
		for _, c := range x.Children {
			if readsLine(c) {
				return true
			}
		}
	case Leaf:
		return x.Op == OpSearch || x.Field == colRaw
	}
	return false
}

// rawRange reports whether n holds a range on raw.
func rawRange(n Node) bool {
	switch x := n.(type) {
	case Group:
		for _, c := range x.Children {
			if rawRange(c) {
				return true
			}
		}
	case Leaf:
		if x.Field == colRaw {
			switch x.Op {
			case OpGt, OpGte, OpLt, OpLte:
				return true
			}
		}
	}
	return false
}

func referencesPromoted(n Node, promoted promote.Snapshot) bool {
	if n == nil || promoted.Len() == 0 {
		return false
	}
	switch x := n.(type) {
	case Group:
		for _, c := range x.Children {
			if referencesPromoted(c, promoted) {
				return true
			}
		}
	case Leaf:
		_, ok := promoted.Lookup(x.Field)
		return ok
	}
	return false
}

// facetExpr returns the SQL that groups a facet's values on a segment
// with the given layout, and the expression that renders a grouped
// value as text. A promoted field groups by its typed value (the
// column, or the same value from the JSON) and renders it with
// promote.FormatSQL, so both kinds of segment count the same values
// under the same text.
func facetExpr(field string, promoted promote.Snapshot, layout Layout) (value string, render func(string) string, err error) {
	if f, expr, ok := PromotedExpr(field, promoted, layout); ok {
		return expr, func(v string) string { return promote.FormatSQL(v, f.Type) }, nil
	}
	fe, err := facetFieldExpr(field)
	if err != nil {
		return "", nil, err
	}
	return fe, func(v string) string { return v }, nil
}
