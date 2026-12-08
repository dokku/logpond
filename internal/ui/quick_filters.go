package ui

import (
	"encoding/json"
	"html/template"
	"strconv"
	"strings"
)

// Quick filter actions on expanded result rows (PRD §7.12.3): each
// attribute row gets "Filter to value" and "Exclude" buttons, and the
// row detail gets a "Copy raw JSON" button. The markup lives in the
// row-attr-actions and row-detail-actions slots, the behavior in
// static/js/45-quick-filters.js.

func init() {
	registerIcons(map[string]template.HTML{
		"zoom-in":  lucide(`<circle cx="11" cy="11" r="8"/><line x1="21" x2="16.65" y1="21" y2="16.65"/><line x1="11" x2="11" y1="8" y2="14"/><line x1="8" x2="14" y1="11" y2="11"/>`),
		"zoom-out": lucide(`<circle cx="11" cy="11" r="8"/><line x1="21" x2="16.65" y1="21" y2="16.65"/><line x1="8" x2="14" y1="11" y2="11"/>`),
		"copy":     lucide(`<rect width="14" height="14" x="8" y="8" rx="2" ry="2"/><path d="M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2"/>`),
	})
}

// QuickFilterType is the value type the client quotes a quick filter
// token by (composeFacetToken): "number" leaves the value bare, "string"
// and "bool" quote it only when the parser would read it back as
// something else. It is empty when the row cannot be filtered from the
// search bar: a null, array or object value, or a key the search syntax
// cannot write as an `@a.b` path.
func (d attrSlotData) QuickFilterType() string {
	path, isAttr := strings.CutPrefix(d.Field, "@")
	if !isAttr {
		// Core columns (source, host) are strings.
		return "string"
	}
	if !quickFilterPath(path) {
		return ""
	}
	// Walk the event's attributes instead of trusting the flattened key,
	// so a top-level key that itself holds a dot (which `@a.b` would read
	// as a nested path) is left without actions.
	var val any = d.Event.Attributes
	for _, seg := range strings.Split(path, ".") {
		m, ok := val.(map[string]any)
		if !ok {
			return ""
		}
		if val, ok = m[seg]; !ok {
			return ""
		}
	}
	switch x := val.(type) {
	case string:
		return "string"
	case bool:
		return "bool"
	case json.Number:
		return quickFilterNumberType(x.String())
	case float64:
		return quickFilterNumberType(strconv.FormatFloat(x, 'f', -1, 64))
	}
	return ""
}

// quickFilterNumberType leaves a number bare only when the parser reads
// the bare token back as the same text it compares against. Anything
// else (`1.0`, `1e3`, integers past int64) is quoted so it matches the
// stored text exactly.
func quickFilterNumberType(text string) string {
	if n, err := strconv.ParseInt(text, 10, 64); err == nil {
		if strconv.FormatInt(n, 10) == text {
			return "number"
		}
		return "string"
	}
	if f, err := strconv.ParseFloat(text, 64); err == nil && strconv.FormatFloat(f, 'f', -1, 64) == text {
		return "number"
	}
	return "string"
}

// quickFilterPath reports whether path can follow `@` in the search
// syntax: dot-separated, non-empty segments of the lexer's identifier
// characters, with no wildcard.
func quickFilterPath(path string) bool {
	for _, seg := range strings.Split(path, ".") {
		if seg == "" {
			return false
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '/' || c == '+'
			if !ok {
				return false
			}
		}
	}
	return true
}
