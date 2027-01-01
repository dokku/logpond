package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The match cache's consumers (#269): the histogram, the count and a
// search sorted on timestamp alone use a sealed segment's entry instead
// of evaluating the clause over its bodies.

// formMatchKeys is the search's statement over an entry's rows.
const formMatchKeys stmtForm = "match_keys"

// matchCandidatesMax is the most rows the search's statement over an
// entry takes; with more it runs today's statement.
const matchCandidatesMax = 4096

// matchHistogram adds segment s's matches of w to the histogram from its
// entry. used is false when it has none.
func (e *Executor) matchHistogram(ctx context.Context, s catalog.Segment, w *segmentWhere, ivMs int64, add func(b, n int64)) (used bool, err error) {
	key, _, ok := e.matchKeyFor(ctx, s, w)
	if !ok {
		return false, nil
	}
	m, err := e.awaitMatch(ctx, key, waitBuild)
	if err != nil || m == nil || m.over {
		return false, err
	}
	release, ok, err := e.checkMatch(ctx, m)
	if err != nil || !ok {
		return false, err
	}
	defer release()
	got := map[int64]int64{}
	for i := range m.rows.ms {
		got[m.rows.msAt(i)/ivMs]++
	}
	for b, n := range got {
		add(b, n)
	}
	return true, nil
}

// matchCount is segment s's count of w's matches, at most limit, from
// its entry; it does not wait for one. used is false when it has none.
func (e *Executor) matchCount(ctx context.Context, s catalog.Segment, w *segmentWhere, limit int64) (n int64, used bool, err error) {
	key, _, ok := e.matchKeyFor(ctx, s, w)
	if !ok {
		return 0, false, nil
	}
	m, err := e.awaitMatch(ctx, key, noWait)
	if err != nil || m == nil || m.over {
		return 0, false, err
	}
	release, ok, err := e.checkMatch(ctx, m)
	if err != nil || !ok {
		return 0, false, err
	}
	release()
	return min(int64(m.rows.len()), limit), true, nil
}

// matchSearch reads the first limit rows of sealed segment s for a
// search sorted on timestamp alone from its entry: the rows its times
// place on the page, their exact order and the cursor taken by a
// statement that reads only the timestamp, then the fetch. used is false
// when it has no entry, or the page's candidates are too many.
func (e *Executor) matchSearch(ctx context.Context, s catalog.Segment, w *segmentWhere, cursor *cursorState, desc bool, cursorC Compiled, orderBy string, limit int) (evs []ResultEvent, scanned int64, used bool, err error) {
	key, _, ok := e.matchKeyFor(ctx, s, w)
	if !ok {
		return nil, 0, false, nil
	}
	m, err := e.awaitMatch(ctx, key, waitBuild)
	if err != nil || m == nil || m.over {
		return nil, 0, false, err
	}
	cand, ok := matchCandidates(m, cursor, desc, limit)
	if !ok {
		return nil, 0, false, nil
	}
	if len(cand) == 0 {
		// Nothing on the page; the segment must still be the entry's.
		release, ok, err := e.checkMatch(ctx, m)
		if err != nil || !ok {
			return nil, 0, false, err
		}
		release()
		return nil, 0, true, nil
	}
	window := w.window()
	var positions []int64
	var keySeg catalog.Segment
	// The filter is not in the statement: the entry's rows matched it.
	keysWhere := CombineAnd(window, cursorC)
	err = e.runSealed(ctx, sealedStmt{
		seg: s, form: formMatchKeys, sameFile: m.key.file,
		where: func(Layout) (Compiled, error) { return keysWhere, nil },
		reads: func(Layout) readSet { return readSet{} },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			keySeg = seg
			positions = positions[:0]
			where := keysWhere
			args := append([]any{}, where.Args...)
			for _, p := range cand {
				args = append(args, p)
			}
			q := "SELECT file_row_number FROM " + f.positions(seg.LocalPath.String) + " WHERE "
			if where.SQL != "" {
				q += "(" + where.SQL + ") AND "
			}
			q += "file_row_number IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(cand)), ", ") + ")"
			q += " ORDER BY " + orderBy + fmt.Sprintf(" LIMIT %d", limit)
			rows, err := conn.QueryContext(ctx, q, args...)
			if err != nil {
				return false, fmt.Errorf("querying sealed keys: %w", err)
			}
			defer rows.Close()
			for rows.Next() {
				var p int64
				if err := rows.Scan(&p); err != nil {
					return false, fmt.Errorf("scanning sealed keys: %w", err)
				}
				positions = append(positions, p)
			}
			return false, rows.Err()
		},
	})
	if errors.Is(err, errSegmentGone) {
		// Removed, or another file under the id: the entry is stale, and
		// today's statement finds out which.
		e.matchCache().drop(m)
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, err
	}
	if len(positions) == 0 {
		return nil, 0, true, nil
	}
	evs, err = e.fetchSealedRows(ctx, keySeg, m.key.file, window, positions)
	if errors.Is(err, errSegmentGone) {
		e.matchCache().drop(m)
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, err
	}
	return evs, int64(len(positions)), true, nil
}

// matchCandidates is the entry's rows that can be on a page of limit
// rows in timestamp order after cursor: by their times in milliseconds,
// every row in the cursor's millisecond (the cursor decides), and the
// first limit rows past it with every row tied with the last of them.
// The exact order and cursor leave the page's rows among them. ok is
// false with more than matchCandidatesMax, or a cursor without a time.
func matchCandidates(m *matchEntry, cursor *cursorState, desc bool, limit int) ([]int64, bool) {
	var cms int64
	hasCursor := cursor != nil
	if hasCursor {
		if len(cursor.vals) == 0 {
			return nil, false
		}
		t, ok := cursor.vals[0].(time.Time)
		if !ok {
			return nil, false
		}
		cms = duckdb.EpochMs(t)
	}
	// before reports whether ms a comes before ms b in the order.
	before := func(a, b int64) bool {
		if desc {
			return a > b
		}
		return a < b
	}
	r := m.rows
	var at, past []int
	for i := range r.ms {
		ms := r.msAt(i)
		switch {
		case !hasCursor || before(cms, ms):
			past = append(past, i)
		case ms == cms:
			at = append(at, i)
		}
	}
	slices.SortFunc(past, func(a, b int) int {
		switch {
		case before(r.msAt(a), r.msAt(b)):
			return -1
		case before(r.msAt(b), r.msAt(a)):
			return 1
		}
		return 0
	})
	if len(past) > limit {
		last := r.msAt(past[limit-1])
		n := limit
		for n < len(past) && r.msAt(past[n]) == last {
			n++
		}
		past = past[:n]
	}
	if len(at)+len(past) > matchCandidatesMax {
		return nil, false
	}
	out := make([]int64, 0, len(at)+len(past))
	for _, i := range at {
		out = append(out, int64(r.pos[i]))
	}
	for _, i := range past {
		out = append(out, int64(r.pos[i]))
	}
	return out, true
}
