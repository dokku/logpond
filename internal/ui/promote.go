package ui

import (
	"html/template"
	"strings"

	"github.com/dokku/logpond/internal/promote"
)

// #154: the facet header menu offers "Promote this field" on attribute
// facets that aren't promoted yet, "Copy field name" to everyone, and
// "Edit facet in Admin". Promote and Edit are admin-only.

func init() {
	registerIcons(map[string]template.HTML{
		"ellipsis": lucide(`<circle cx="12" cy="12" r="1"/><circle cx="19" cy="12" r="1"/><circle cx="5" cy="12" r="1"/>`),
		"pin":      lucide(`<path d="M12 17v5"/><path d="M9 10.76a2 2 0 0 1-1.11 1.79l-1.78.9A2 2 0 0 0 5 15.24V16a1 1 0 0 0 1 1h12a1 1 0 0 0 1-1v-.76a2 2 0 0 0-1.11-1.79l-1.78-.9A2 2 0 0 1 15 10.76V7a1 1 0 0 1 1-1 2 2 0 0 0 0-4H8a2 2 0 0 0 0 4 1 1 0 0 1 1 1z"/>`),
	})
}

// markFacetMenus sets the menu flags on each sidebar facet. known
// reports whether a field is promoted by any source, in any status
// (promote.Registry.Known), so a parked field doesn't offer Promote.
func markFacetMenus(views []facetView, known func(string) bool, isAdmin bool) {
	for i := range views {
		v := &views[i]
		v.EditInAdmin = isAdmin
		v.Promotable = false
		if !isAdmin {
			continue
		}
		field := v.PromoteField()
		if field == "" || promote.ValidateName(field) != nil {
			continue
		}
		v.Promotable = known == nil || !known(field)
	}
}

// PromoteField is the attributes path of an attribute facet
// ("@http.endpoint" gives "attributes.http.endpoint"), or "" for a core
// facet.
func (f facetView) PromoteField() string {
	rest, ok := strings.CutPrefix(f.Field, "@")
	if !ok || rest == "" {
		return ""
	}
	return promote.AttributePrefix + rest
}
