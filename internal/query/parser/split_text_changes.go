package parser

import (
	"encoding/json"
	"strings"

	"github.com/dokku/logpond/internal/query"
)

// SplitTextTerms returns the free-text terms of a saved query's body
// whose results may differ since #143 stored each message once, as
// query.SplitChange tells: a term with a `"` or a `\`, a wildcard word
// whose `*` or `?` could reach across the edge of the message, and a
// term with the escaped spelling of a control character. Free text
// then reads an event's message and the rest of its line, not the line
// with the message inside it, so such a term may no longer match a
// split event. Each is written as the search syntax writes it. The terms come from the
// body's raw search, its q, and the search leaves of its filters; a
// field that does not decode or parse holds none.
func SplitTextTerms(queryJSON string) []string {
	var body struct {
		Q       string            `json:"q"`
		Search  string            `json:"search"`
		Filter  json.RawMessage   `json:"filter"`
		Filters []json.RawMessage `json:"filters"`
	}
	_ = json.Unmarshal([]byte(queryJSON), &body)
	var out []string
	add := func(search string) {
		for _, t := range query.AllSearchTerms(search) {
			if query.SplitChange(t) != "" {
				out = append(out, t.Text)
			}
		}
	}
	leaves := func(n query.Node) { walkSearchLeaves(n, add) }
	add(body.Search)
	if strings.TrimSpace(body.Q) != "" {
		if res, err := ParseStored(body.Q); err == nil {
			add(res.Search)
			if res.Filter != nil {
				leaves(res.Filter)
			}
		}
	}
	for _, raw := range append([]json.RawMessage{body.Filter}, body.Filters...) {
		if len(raw) == 0 {
			continue
		}
		if n, err := query.UnmarshalNode(raw); err == nil {
			leaves(n)
		}
	}
	return out
}
