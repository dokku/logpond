// Package flatattrs names the attribute columns of a flat (CSV) output
// and fills its rows. The search view's CSV export and the reader CLI's
// csv format both use it, so their columns agree.
//
// A nested attribute is named by joining its keys with dots:
// `{"http":{"status":500}}` gives `http.status`. A key that holds a dot
// joins to the same name as a nested path, so `{"a.b":1,"a":{"b":2}}`
// has two values named `a.b`. When one event holds two values under one
// name, that name's column is split: each of its paths gets a column
// named in the quoted path form the search bar reads (#224), `"a.b"`
// for the dotted key and `a.b` for the nested path (#384). A name no
// event holds twice keeps its one plain column.
package flatattrs

import (
	"encoding/json"
	"slices"
	"sort"
	"strings"

	"github.com/dokku/logpond/internal/fieldpath"
)

// walk decodes raw, an attributes object, and calls leaf for each of
// its leaves with the leaf's plain dotted name, its keys and its value.
// keys is only valid during the call. Leaf values are kept as decoded
// (json.Number for numbers). Arrays and empty objects are leaves.
// Invalid JSON has no leaves.
func walk(raw string, leaf func(name string, keys []string, v any)) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var attrs map[string]any
	if err := dec.Decode(&attrs); err != nil {
		return
	}
	var keys []string
	var visit func(prefix string, m map[string]any)
	visit = func(prefix string, m map[string]any) {
		for k, v := range m {
			keys = append(keys, k)
			if child, ok := v.(map[string]any); ok && len(child) > 0 {
				visit(prefix+k+".", child)
			} else {
				leaf(prefix+k, keys, v)
			}
			keys = keys[:len(keys)-1]
		}
	}
	visit("", attrs)
}

// dotted reports whether one of the keys behind name holds a dot, which
// is when name has more dots than its keys have joins.
func dotted(name string, keys []string) bool {
	return strings.Count(name, ".") != len(keys)-1
}

// plainPath is the quoted form of the one path behind name whose keys
// hold no dot.
func plainPath(name string) string {
	return fieldpath.QueryPathOf(strings.Split(name, "."))
}

// nameInfo is what a Collector knows about one plain name.
type nameInfo struct {
	// nested is set when the name was seen with keys that hold no dot.
	nested bool
	// dotted holds the keys of each path seen for the name with a key
	// that holds a dot. A name has few such paths, and nearly always
	// one, so finding a path again is a short scan that allocates
	// nothing; their quoted forms are only written for the columns.
	dotted [][]string
	// split is set when one event held two values under the name.
	split bool
}

// paths returns the quoted form of every path seen for name, sorted.
func (n *nameInfo) paths(name string) []string {
	out := make([]string, 0, len(n.dotted)+1)
	for _, keys := range n.dotted {
		out = append(out, fieldpath.QueryPathOf(keys))
	}
	if n.nested {
		out = append(out, plainPath(name))
	}
	sort.Strings(out)
	return out
}

// Collector is the first pass over the events of a flat output: it
// gathers their attribute names. It holds the names, never the values.
type Collector struct {
	names map[string]*nameInfo
	// row holds the names of the event being added.
	row map[string]struct{}
}

// NewCollector returns an empty Collector.
func NewCollector() *Collector {
	return &Collector{names: map[string]*nameInfo{}, row: map[string]struct{}{}}
}

// Add records the attribute names of one event's attributes object.
func (c *Collector) Add(raw string) {
	clear(c.row)
	walk(raw, func(name string, keys []string, _ any) {
		info := c.names[name]
		if info == nil {
			info = &nameInfo{}
			c.names[name] = info
		}
		if dotted(name, keys) {
			if !slices.ContainsFunc(info.dotted, func(seen []string) bool { return slices.Equal(seen, keys) }) {
				info.dotted = append(info.dotted, slices.Clone(keys))
			}
		} else {
			info.nested = true
		}
		if _, twice := c.row[name]; twice {
			info.split = true
		}
		c.row[name] = struct{}{}
	})
}

// Columns returns the columns for the events added so far.
//
// They are ordered by plain name, so a split never moves another
// column, and the columns of a split name sit together, ordered by
// their quoted form.
func (c *Collector) Columns() *Columns {
	// A split name's quoted column can spell the plain name of another
	// column, when that name's keys hold quotes. That name is split as
	// well, which gives it a different, quoted spelling, until no two
	// columns share a name. Quoted forms never repeat: each reads back
	// as its own keys.
	for again := true; again; {
		again = false
		quoted := map[string]struct{}{}
		for name, info := range c.names {
			if info.split {
				for _, p := range info.paths(name) {
					quoted[p] = struct{}{}
				}
			}
		}
		for name, info := range c.names {
			if _, taken := quoted[name]; taken && !info.split {
				info.split = true
				again = true
			}
		}
	}

	names := make([]string, 0, len(c.names))
	for name := range c.names {
		names = append(names, name)
	}
	sort.Strings(names)
	cols := &Columns{index: make(map[string]int, len(names))}
	for _, name := range names {
		info := c.names[name]
		if !info.split {
			cols.index[name] = len(cols.names)
			cols.names = append(cols.names, name)
			continue
		}
		if cols.split == nil {
			cols.split = map[string]map[string]int{}
		}
		byPath := map[string]int{}
		for _, p := range info.paths(name) {
			byPath[p] = len(cols.names)
			cols.names = append(cols.names, p)
		}
		cols.split[name] = byPath
	}
	return cols
}

// Columns is the ordered attribute columns of a flat output.
type Columns struct {
	names []string
	// index is the column of each plain name that is not split.
	index map[string]int
	// split is, for each split plain name, the column of each of its
	// paths by quoted form.
	split map[string]map[string]int
}

// Names returns the column names in order, without the `attributes.`
// prefix. The caller must not change the slice.
func (c *Columns) Names() []string { return c.names }

// Len is the number of columns.
func (c *Columns) Len() int { return len(c.names) }

// Fill writes one event's attribute values into cells, one cell per
// column, each rendered with render. A column the event has no value
// for gets render(nil). An attribute with no column, one the Collector
// never saw, is left out.
func (c *Columns) Fill(cells []string, raw string, render func(any) string) {
	if len(c.names) == 0 {
		return
	}
	empty := render(nil)
	for i := range cells {
		cells[i] = empty
	}
	walk(raw, func(name string, keys []string, v any) {
		i, ok := c.index[name]
		if !ok {
			byPath, isSplit := c.split[name]
			if !isSplit {
				return
			}
			if i, ok = byPath[fieldpath.QueryPathOf(keys)]; !ok {
				return
			}
		}
		if i < len(cells) {
			cells[i] = render(v)
		}
	})
}
