package ui

import (
	"html/template"
	"net/url"
	"time"

	"github.com/dokku/logpond/internal/query"
)

// Export of the current results as NDJSON or CSV (PRD §7.12.6). The
// Export menu in the results header (slots/results-header-actions/
// 47-export.html, static/js/47-export.js) links to GET /api/query/export
// (§13.27) with the query, the exact time range and the sort of the
// search that produced the results, so a download matches what the
// list shows even when the range was a preset such as "Last 1 hour".

func init() {
	registerIcons(map[string]template.HTML{
		"download": lucide(`<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" x2="12" y1="15" y2="3"/>`),
	})
}

// exportSearch is the search behind a results list, as the export
// endpoint takes it.
type exportSearch struct {
	Q        string
	From, To time.Time
	// Sort is "asc" or "desc" (timestamp order).
	Sort string
}

// newExportSearch records the search a results list answered. req is the
// executed request, so a preset range is already resolved to absolute
// bounds.
func newExportSearch(req query.Request, q string) exportSearch {
	sort := "desc"
	if len(req.Sort) > 0 && req.Sort[0].Field == "timestamp" && req.Sort[0].Order == "asc" {
		sort = "asc"
	}
	return exportSearch{Q: q, From: query.JSONTime(req.From), To: query.JSONTime(req.To), Sort: sort}
}

// Ready reports whether the results came from a search the export can
// repeat.
func (e exportSearch) Ready() bool { return !e.From.IsZero() && !e.To.IsZero() }

// Href is the export download link for format ("ndjson" or "csv").
func (e exportSearch) Href(format string) string {
	v := url.Values{}
	v.Set("format", format)
	if e.Q != "" {
		v.Set("q", e.Q)
	}
	v.Set("from", e.From.Format(time.RFC3339Nano))
	v.Set("to", e.To.Format(time.RFC3339Nano))
	v.Set("sort", e.Sort)
	return "/api/query/export?" + v.Encode()
}

// RowCap is the export row cap with thousand separators.
func (e exportSearch) RowCap() string { return formatCount(query.ExportMaxRows) }
