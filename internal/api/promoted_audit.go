package api

import (
	"net/http"

	"github.com/dokku/logpond/internal/audit"
)

// promoteAudit is #154's promotion audit hook, filled by #157 (plan
// section 19a item 4): it names the entry before the registry write and
// adds the before and after state once the write succeeded.
func promoteAudit(r *http.Request, action, field string, details map[string]any) func(before, after map[string]any) {
	ctx := r.Context()
	var target audit.Target
	if field != "" {
		target = audit.Target{Type: "promoted_attribute", ID: field, Name: field}
	}
	audit.Annotate(ctx, action, target, details)
	return func(before, after map[string]any) {
		audit.SetChange(ctx, before, after)
	}
}
