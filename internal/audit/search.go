package audit

import (
	"context"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// Search limits (section 14a).
const (
	DefaultPageSize = 50
	MaxPageSize     = 500
	listTimeout     = 5 * time.Second
	facetTimeout    = 2 * time.Second
	facetTop        = 10
	DefaultRange    = 7 * 24 * time.Hour
)

// SearchRequest is one audit log query.
type SearchRequest struct {
	Query    string
	From, To time.Time
	Before   int64
	Limit    int
	// Facets also computes the sidebar counts.
	Facets bool
}

// FacetCounts is one sidebar facet: the top values and how many other
// values there are.
type FacetCounts struct {
	Values []catalog.AuditFacetValue
	More   int64
}

// SearchResult is a page of events plus the sidebar counts.
type SearchResult struct {
	Events     []catalog.AuditEvent
	NextBefore int64 // 0 when there are no older events
	Total      int64
	Facets     map[string]FacetCounts // who, action, result
}

// Filter compiles a request's query and time range.
func (req SearchRequest) Filter(now time.Time) (catalog.AuditFilter, error) {
	c, err := CompileQuery(req.Query)
	if err != nil {
		return catalog.AuditFilter{}, err
	}
	to, from := req.To, req.From
	if to.IsZero() {
		to = now.Add(time.Minute)
	}
	if from.IsZero() {
		from = to.Add(-DefaultRange)
	}
	return catalog.AuditFilter{Where: c.Where, Args: c.Args, From: from, To: to}, nil
}

// Search runs a request on the read-only catalog handle.
func Search(ctx context.Context, reader *catalog.Catalog, req SearchRequest) (SearchResult, error) {
	f, err := req.Filter(time.Now())
	if err != nil {
		return SearchResult{}, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = DefaultPageSize
	}
	limit = min(limit, MaxPageSize)
	lctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	rows, err := reader.ListAuditEvents(lctx, f, req.Before, limit+1)
	if err != nil {
		return SearchResult{}, err
	}
	out := SearchResult{Events: rows}
	if len(rows) > limit {
		out.Events = rows[:limit]
		out.NextBefore = rows[limit-1].ID
	}
	if req.Facets {
		if out.Total, err = reader.CountAuditEvents(lctx, f); err != nil {
			return SearchResult{}, err
		}
		out.Facets = map[string]FacetCounts{}
		for name, col := range map[string]string{"who": "actor_name", "action": "action", "result": "outcome"} {
			fctx, fcancel := context.WithTimeout(ctx, facetTimeout)
			vals, more, err := reader.AuditFacet(fctx, f, col, facetTop)
			fcancel()
			if err != nil {
				continue
			}
			if name == "result" {
				for i := range vals {
					if vals[i].Value == OutcomeFailure {
						vals[i].Value = "failed"
					}
				}
			}
			out.Facets[name] = FacetCounts{Values: vals, More: more}
		}
	}
	return out, nil
}
