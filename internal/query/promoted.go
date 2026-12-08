package query

import (
	"context"
	"fmt"
	"strings"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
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
// once per segment; otherwise one compilation serves every segment.
type segmentWhere struct {
	head     []Compiled
	filter   Node
	tail     []Compiled
	promoted promote.Snapshot
	static   *Compiled
}

// newSegmentWhere compiles filter between head and tail. A filter that
// does not compile returns the error wrapped in ErrInvalidFilter.
func newSegmentWhere(filter Node, promoted promote.Snapshot, head []Compiled, tail ...Compiled) (*segmentWhere, error) {
	w := &segmentWhere{head: head, filter: filter, tail: tail, promoted: promoted}
	c, err := w.compile(nil)
	if err != nil {
		return nil, err
	}
	if !referencesPromoted(filter, promoted) {
		w.static = &c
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
	parts := append(append(append([]Compiled{}, w.head...), filterC), w.tail...)
	return CombineAnd(parts...), nil
}

// needsLayout reports whether the clause depends on the segment's
// promoted columns.
func (w *segmentWhere) needsLayout() bool { return w.static == nil }

// forLayout returns the clause for a segment with the given layout.
func (w *segmentWhere) forLayout(layout Layout) (Compiled, error) {
	if w.static != nil {
		return *w.static, nil
	}
	return w.compile(layout)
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

// sealedLayout returns the promoted columns stored in sealed segment s,
// read from its Parquet schema through conn. Sealed files never change
// under one path and checksum, so the answer is cached for the life of
// the process.
func (e *Executor) sealedLayout(ctx context.Context, conn *duckdb.Connection, s catalog.Segment) (Layout, error) {
	key := s.LocalPath.String + "|" + s.ParquetSHA256.String
	e.layoutMu.Lock()
	l, ok := e.layouts[key]
	e.layoutMu.Unlock()
	if ok {
		return l, nil
	}
	src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(s.LocalPath.String))
	rows, err := conn.DB().QueryContext(ctx, "DESCRIBE SELECT * FROM "+src)
	if err != nil {
		return nil, fmt.Errorf("reading segment schema: %w", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	l = Layout{}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("scanning segment schema: %w", err)
		}
		name, _ := vals[0].(string)
		typ, _ := vals[1].(string)
		if strings.HasPrefix(name, AttributePrefix) {
			l[name] = typ
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	e.layoutMu.Lock()
	if e.layouts == nil {
		e.layouts = map[string]Layout{}
	}
	e.layouts[key] = l
	e.layoutMu.Unlock()
	return l, nil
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
