package audit

import (
	"cmp"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// Limits on successes marked MergeRepeats (#412). A user's first
// repeatsWritten of an action in a window are written as they happen. The
// rest are merged when the window ends, into a row for each sign-in and
// address, so that a row never credits one client with another's, and one
// more row for those past maxMergedClients.
const (
	repeatsWritten   = 5
	repeatsWindow    = 10 * time.Minute
	maxMergedClients = 5
	// A merged row lists its distinct queries up to these limits, which
	// keep it well under maxDetailsBytes.
	maxMergedQueries     = 20
	maxMergedQueryLen    = 512
	maxMergedQueriesJSON = 6 << 10
)

// repeatWindow is one user's events of one action.
type repeatWindow struct {
	opened time.Time
	n      int
	merged map[string]*mergedRow // by client; "" is the clients past the limit
}

type mergedRow struct {
	row     catalog.AuditEvent
	queries []string
	size    int  // of queries, as JSON
	more    bool // a query was left out or cut
	note    string
}

type repeats struct {
	mu      sync.Mutex
	windows map[string]*repeatWindow
	// rows counts the merged rows in windows. At maxWindows, the failure
	// log's cap, a user gets no more rows than the one that names no
	// client. The number of windows has the same cap.
	rows int
	// rest merges what comes from users past the cap.
	rest *repeatWindow
}

// add counts one event and reports whether to write it now. user and
// client are the keys the limits go by. closed holds the rows of the
// user's earlier window when that one has ended.
func (p *repeats) add(row catalog.AuditEvent, user, client, query string, now time.Time) (write bool, closed []catalog.AuditEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.windows[user]
	if w != nil && now.Sub(w.opened) >= repeatsWindow {
		closed = p.close(user)
		w = nil
	}
	if w == nil && len(p.windows) >= maxWindows {
		if p.rest == nil {
			p.rest = &repeatWindow{opened: now, merged: map[string]*mergedRow{}}
		}
		row.ActorUserID, row.ActorName, row.ActorKind = "", System.Name, System.Kind
		p.rest.merge(anyClient(row), "", query, "other_users")
		return false, closed
	}
	if w == nil {
		if p.windows == nil {
			p.windows = map[string]*repeatWindow{}
		}
		w = &repeatWindow{opened: now, merged: map[string]*mergedRow{}}
		p.windows[user] = w
	}
	w.n++
	if w.n <= repeatsWritten {
		return true, closed
	}
	note := ""
	if w.merged[client] == nil {
		if _, other := w.merged[""]; other || len(w.merged) >= maxMergedClients || p.rows >= maxWindows {
			row, client, note = anyClient(row), "", "other_clients"
		}
		if w.merged[client] == nil {
			p.rows++
		}
	}
	w.merge(row, client, query, note)
	return false, closed
}

// anyClient clears what a row of several clients can't say.
func anyClient(row catalog.AuditEvent) catalog.AuditEvent {
	row.AuthMethod, row.TokenName, row.ClientIP = MethodNone, "", ""
	return row
}

func (w *repeatWindow) merge(row catalog.AuditEvent, client, query, note string) {
	m := w.merged[client]
	if m == nil {
		m = &mergedRow{row: row, note: note}
		w.merged[client] = m
	} else {
		m.row.RepeatCount++
		m.row.LastAt = sql.NullTime{Time: row.At, Valid: true}
	}
	if len(query) > maxMergedQueryLen {
		query, m.more = cut(query, maxMergedQueryLen)+"...", true
	}
	if slices.Contains(m.queries, query) {
		return
	}
	b, _ := json.Marshal(query)
	if len(m.queries) >= maxMergedQueries || m.size+len(b) > maxMergedQueriesJSON {
		m.more = true
		return
	}
	// A copy, so it doesn't keep the request's whole URL in memory.
	m.queries, m.size = append(m.queries, strings.Clone(query)), m.size+len(b)
}

// tick ends the windows that are over (all of them with closeAll) and
// returns their rows.
func (p *repeats) tick(now time.Time, closeAll bool) []catalog.AuditEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []catalog.AuditEvent
	for user, w := range p.windows {
		if closeAll || now.Sub(w.opened) >= repeatsWindow {
			out = append(out, p.close(user)...)
		}
	}
	if p.rest != nil && (closeAll || now.Sub(p.rest.opened) >= repeatsWindow) {
		out = append(out, p.rest.rows()...)
		p.rest = nil
	}
	return out
}

func (p *repeats) close(user string) []catalog.AuditEvent {
	w := p.windows[user]
	p.rows -= len(w.merged)
	delete(p.windows, user)
	return w.rows()
}

// rows is the window's merged rows, oldest first.
func (w *repeatWindow) rows() []catalog.AuditEvent {
	var out []catalog.AuditEvent
	for _, m := range w.merged {
		details := map[string]any{"queries": m.queries}
		if m.more {
			details["more_queries"] = true
		}
		if m.note != "" {
			details[m.note] = true
		}
		m.row.DetailsJSON = encodeDetails(details)
		out = append(out, m.row)
	}
	slices.SortFunc(out, func(a, b catalog.AuditEvent) int {
		return cmp.Or(a.At.Compare(b.At), cmp.Compare(a.ClientIP, b.ClientIP))
	})
	return out
}
