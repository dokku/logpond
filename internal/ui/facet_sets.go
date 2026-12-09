package ui

import "html/template"

// Saved facet sets (#79, PRD §7.4.4): the Customize facets panel in the
// facets-sidebar slot. The markup is slots/facets-sidebar/79-facet-sets.html,
// the behavior static/js/79-facet-sets.js, and the sets come from the
// JSON API (/api/facet-sets, PRD §13.28).
func init() {
	registerIcons(map[string]template.HTML{
		"arrow-up":           lucide(`<path d="m5 12 7-7 7 7"/><path d="M12 19V5"/>`),
		"arrow-down":         lucide(`<path d="M12 5v14"/><path d="m19 12-7 7-7-7"/>`),
		"grip-vertical":      lucide(`<circle cx="9" cy="12" r="1"/><circle cx="9" cy="5" r="1"/><circle cx="9" cy="19" r="1"/><circle cx="15" cy="12" r="1"/><circle cx="15" cy="5" r="1"/><circle cx="15" cy="19" r="1"/>`),
		"sliders-horizontal": lucide(`<line x1="21" x2="14" y1="4" y2="4"/><line x1="10" x2="3" y1="4" y2="4"/><line x1="21" x2="12" y1="12" y2="12"/><line x1="8" x2="3" y1="12" y2="12"/><line x1="21" x2="16" y1="20" y2="20"/><line x1="12" x2="3" y1="20" y2="20"/><line x1="14" x2="14" y1="2" y2="6"/><line x1="8" x2="8" y1="10" y2="14"/><line x1="16" x2="16" y1="18" y2="22"/>`),
	})
}
