package facets

import "reflect"

// AuditChange is a facet's audit before/after shape, with the API's
// field names. Built-in facets add where the cap comes from and the UI
// cap (nil for none), so saving a UI cap that config overrides still
// shows as a change (#155).
func AuditChange(d Definition) map[string]any {
	m := map[string]any{"name": d.Name, "field": d.Field, "display_label": d.DisplayLabel,
		"cardinality_cap": d.CardinalityCap, "value_type": d.ValueType}
	if d.Kind == KindBuiltin {
		m["cap_source"] = string(d.CapSource)
		if d.UICap > 0 {
			m["ui_cardinality_cap"] = d.UICap
		} else {
			m["ui_cardinality_cap"] = nil
		}
	}
	return m
}

// AuditChanges returns the before and after audit maps of an update,
// and false when nothing changed (no change is recorded then).
func AuditChanges(before, after Definition) (b, a map[string]any, changed bool) {
	b, a = AuditChange(before), AuditChange(after)
	return b, a, !reflect.DeepEqual(b, a)
}
