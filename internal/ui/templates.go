package ui

import (
	"fmt"
	"html/template"
	"io/fs"
	"net/url"
	"path"
	"sort"
	"strings"
)

// templates wraps the parsed *template.Template tree. The layout +
// page templates each parse alongside every fragment under
// fragments/ so {{template "..."}} works freely within a page.
type templates struct {
	root *template.Template
}

// slotNames lists the extension points the host templates render with
// {{template "slot/<name>" <data>}}. Each slot renders every fragment
// under templates/slots/<name>/ in file name order, and nothing when the
// folder is empty or missing. See docs/internals/ui-layout.md for where
// each slot sits and which data its fragments receive.
var slotNames = []string{
	"topbar-controls",
	"search-toolbar",
	"search-below-bar",
	"search-time-row",
	"facets-sidebar",
	"facet-header-actions",
	"results-header-actions",
	"results-above-list",
	"row-detail-actions",
	"row-attr-actions",
	"page-overlays",
	"search-more-menu",
	"save-query-dialog",
	"admin-overview",
	"admin-segments",
	"admin-facets",
	"admin-sources",
	"admin-users",
	"admin-audit",
	"alerts-page",
}

func loadTemplates(fsys fs.FS) (*templates, error) {
	funcs := template.FuncMap{
		"icon":         icon,
		"levelClass":   levelClass,
		"levelLabel":   levelLabel,
		"formatCount":  formatCount,
		"shorten":      shorten,
		"add":          func(a, b int) int { return a + b },
		"jsonString":   jsonString,
		"safeAttr":     func(s string) template.HTMLAttr { return template.HTMLAttr(s) },
		"safeJS":       func(s string) template.JS { return template.JS(s) },
		"timestampISO": timestampISO,
		"attrSlot":     newAttrSlotData,
		// For a value in an hx-* URL: html/template escapes those as text,
		// not as URLs (#410).
		"pathEscape":  url.PathEscape,
		"queryEscape": url.QueryEscape,
	}

	root := template.New("").Funcs(funcs)

	// Walk templates/ collecting everything. The fragments are siblings
	// to the page templates so a single Parse pass gives every page
	// access to every named block.
	slotFiles := map[string][]string{}
	err := fs.WalkDir(fsys, "templates", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !strings.HasSuffix(p, ".html") {
			return nil
		}
		data, readErr := fs.ReadFile(fsys, p)
		if readErr != nil {
			return readErr
		}
		// The template's logical name is its path under templates/, e.g.
		// "search.html" or "fragments/result_row.html". Defining a name
		// per file lets callers reference fragments by basename.
		name := strings.TrimPrefix(p, "templates/")
		t := root.New(name)
		if _, err := t.Parse(string(data)); err != nil {
			return fmt.Errorf("parsing %s: %w", p, err)
		}
		if rest, ok := strings.CutPrefix(name, "slots/"); ok {
			slot, _, nested := strings.Cut(rest, "/")
			if !nested || path.Dir(rest) != slot {
				return fmt.Errorf("%s: slot fragments live directly under templates/slots/<slot>/", p)
			}
			slotFiles[slot] = append(slotFiles[slot], name)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if err := defineSlots(root, slotFiles); err != nil {
		return nil, err
	}

	return &templates{root: root}, nil
}

// defineSlots adds one "slot/<name>" template per slot that renders the
// slot's fragments in file name order with the data the host passes.
// A folder under templates/slots/ that is not a known slot is an error,
// so a misspelled slot name fails at startup instead of rendering
// nothing.
func defineSlots(root *template.Template, files map[string][]string) error {
	known := map[string]bool{}
	for _, name := range slotNames {
		known[name] = true
	}
	for slot := range files {
		if !known[slot] {
			return fmt.Errorf("templates/slots/%s: unknown slot (known slots: %s)", slot, strings.Join(slotNames, ", "))
		}
	}
	for _, slot := range slotNames {
		names := files[slot]
		sort.Strings(names)
		var body strings.Builder
		for _, name := range names {
			fmt.Fprintf(&body, "{{template %q .}}", name)
		}
		if _, err := root.New("slot/" + slot).Parse(body.String()); err != nil {
			return fmt.Errorf("defining slot %s: %w", slot, err)
		}
	}
	return nil
}

// attrSlotData is what fragments in the row-attr-actions slot receive:
// the expanded event plus one of its attribute rows.
type attrSlotData struct {
	Event eventView
	// Field is the search-syntax path for the row: `@a.b` for an
	// attribute, the column name (`source`, `host`) for a core field.
	Field string
	// Key is the label the row shows.
	Key   string
	Value string
}

func newAttrSlotData(ev eventView, field, key, value string) attrSlotData {
	return attrSlotData{Event: ev, Field: field, Key: key, Value: value}
}

// render executes the named template against the writer. Errors at this
// point are programming errors (template references a missing block); we
// surface them as 500s.
func (t *templates) render(name string, data any) ([]byte, error) {
	var b strings.Builder
	if err := t.root.ExecuteTemplate(&b, name, data); err != nil {
		return nil, fmt.Errorf("rendering %s: %w", name, err)
	}
	return []byte(b.String()), nil
}
