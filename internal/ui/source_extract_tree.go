package ui

import (
	"encoding/json"
	"html"
	"html/template"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/fieldpath"
)

// #159: a sample event's JSON as a tree whose keys carry their
// extraction path, so a click adds the path to a field. It is read with
// a token decoder, which keeps the line's key order (a map would not).

// Limits of one tree, so a huge event can't blow up the page.
const (
	treeMaxDepth = 6
	treeMaxKeys  = 200 // object keys and array elements together
	treeMaxValue = 200 // characters of one value
)

type treeWriter struct {
	b         strings.Builder
	dec       *json.Decoder
	keys      int
	picked    map[string]string // matched path keys -> field
	clickable bool
}

// pathKey identifies a path by its keys alone, for matching a tree
// position with the path a rule matched.
func pathKey(p fieldpath.Path) string {
	parts := make([]string, len(p))
	for i, s := range p {
		parts[i] = s.Key
	}
	return strings.Join(parts, "\x00")
}

func stepsKey(steps []fieldpath.Step) string {
	parts := make([]string, len(steps))
	for i, s := range steps {
		if s.IsIndex {
			parts[i] = strconv.Itoa(s.Index)
		} else {
			parts[i] = s.Key
		}
	}
	return strings.Join(parts, "\x00")
}

// jsonTree renders raw, a JSON object, as an indented tree. picked maps
// the paths the rules matched to their field; those keys are tinted and
// tagged. With clickable set every key is a button carrying its path.
// It returns "" when raw isn't a JSON object.
func jsonTree(raw string, picked map[string]string, clickable bool) template.HTML {
	w := &treeWriter{dec: json.NewDecoder(strings.NewReader(raw)), picked: map[string]string{}, clickable: clickable}
	w.dec.UseNumber()
	for path, field := range picked {
		if p, err := fieldpath.Parse(path); err == nil {
			w.picked[pathKey(p)] = field
		}
	}
	tok, err := w.dec.Token()
	if d, ok := tok.(json.Delim); err != nil || !ok || d != '{' {
		return ""
	}
	if !w.object(nil, 0) {
		return ""
	}
	return template.HTML(w.b.String())
}

func (w *treeWriter) indent(depth int) {
	w.b.WriteString(strings.Repeat("  ", depth))
}

func (w *treeWriter) cut(note string) {
	w.b.WriteString(`<span class="ex-json-cut">` + html.EscapeString(note) + `</span>`)
}

// skip reads and drops the rest of the value whose opening delimiter
// was just read.
func (w *treeWriter) skip() bool {
	depth := 1
	for depth > 0 {
		tok, err := w.dec.Token()
		if err != nil {
			return false
		}
		if d, ok := tok.(json.Delim); ok {
			if d == '{' || d == '[' {
				depth++
			} else {
				depth--
			}
		}
	}
	return true
}

func (w *treeWriter) key(steps []fieldpath.Step, name string) {
	label := html.EscapeString(strconv.Quote(name))
	field := w.picked[stepsKey(steps)]
	class := "ex-key"
	if field != "" {
		class += " ex-key-" + field
	}
	if w.clickable {
		w.b.WriteString(`<button type="button" class="` + class + `" data-path="` + html.EscapeString(fieldpath.Write(steps)) +
			`" x-on:click="pickKey($el)">` + label + `</button>`)
	} else {
		w.b.WriteString(`<span class="` + class + `">` + label + `</span>`)
	}
	if field != "" {
		w.b.WriteString(`<span class="ex-key-tag">` + field + `</span>`)
	}
}

// object writes the members of an object whose '{' was read.
func (w *treeWriter) object(steps []fieldpath.Step, depth int) bool {
	w.b.WriteString("{")
	first := true
	for w.dec.More() {
		tok, err := w.dec.Token()
		if err != nil {
			return false
		}
		name, _ := tok.(string)
		if w.keys >= treeMaxKeys {
			// Past the key budget: read on without writing.
			if !w.dropValue() {
				return false
			}
			if first {
				w.b.WriteString("\n")
				w.indent(depth + 1)
				w.cut("… more keys, cut")
				first = false
			}
			continue
		}
		w.keys++
		if !first {
			w.b.WriteString(",")
		}
		first = false
		w.b.WriteString("\n")
		w.indent(depth + 1)
		next := append(append([]fieldpath.Step{}, steps...), fieldpath.Step{Key: name})
		w.key(next, name)
		w.b.WriteString(": ")
		if !w.value(next, depth+1) {
			return false
		}
		if w.keys >= treeMaxKeys && w.dec.More() {
			w.b.WriteString(",\n")
			w.indent(depth + 1)
			w.cut("… more keys, cut")
		}
	}
	if _, err := w.dec.Token(); err != nil { // the closing brace
		return false
	}
	if !first {
		w.b.WriteString("\n")
		w.indent(depth)
	}
	w.b.WriteString("}")
	return true
}

// dropValue reads one value without writing it.
func (w *treeWriter) dropValue() bool {
	tok, err := w.dec.Token()
	if err != nil {
		return false
	}
	if d, ok := tok.(json.Delim); ok && (d == '{' || d == '[') {
		return w.skip()
	}
	return true
}

// array writes the elements of an array whose '[' was read. An element
// counts against the key budget as a key does, so an event that is one
// long array is cut like an object with too many keys.
func (w *treeWriter) array(steps []fieldpath.Step, depth int) bool {
	w.b.WriteString("[")
	i, cut := 0, false
	for w.dec.More() {
		if w.keys >= treeMaxKeys {
			// Past the budget: read on without writing.
			if !w.dropValue() {
				return false
			}
			if !cut {
				if i > 0 {
					w.b.WriteString(",")
				}
				w.b.WriteString("\n")
				w.indent(depth + 1)
				w.cut("… more items, cut")
				cut = true
			}
			continue
		}
		w.keys++
		if i > 0 {
			w.b.WriteString(",")
		}
		w.b.WriteString("\n")
		w.indent(depth + 1)
		next := append(append([]fieldpath.Step{}, steps...), fieldpath.Step{Index: i, IsIndex: true})
		if !w.value(next, depth+1) {
			return false
		}
		i++
	}
	if _, err := w.dec.Token(); err != nil {
		return false
	}
	if i > 0 || cut {
		w.b.WriteString("\n")
		w.indent(depth)
	}
	w.b.WriteString("]")
	return true
}

func (w *treeWriter) value(steps []fieldpath.Step, depth int) bool {
	tok, err := w.dec.Token()
	if err != nil {
		return false
	}
	switch x := tok.(type) {
	case json.Delim:
		if depth >= treeMaxDepth {
			if x == '{' {
				w.b.WriteString("{")
				w.cut("… cut")
				w.b.WriteString("}")
			} else {
				w.b.WriteString("[")
				w.cut("… cut")
				w.b.WriteString("]")
			}
			return w.skip()
		}
		if x == '{' {
			return w.object(steps, depth)
		}
		return w.array(steps, depth)
	case string:
		cut := false
		if utf8.RuneCountInString(x) > treeMaxValue {
			x, cut = string([]rune(x)[:treeMaxValue]), true
		}
		w.b.WriteString(`<span class="ex-json-str">` + html.EscapeString(strconv.Quote(x)) + `</span>`)
		if cut {
			w.cut("… cut")
		}
	case json.Number:
		w.b.WriteString(html.EscapeString(x.String()))
	case bool:
		w.b.WriteString(strconv.FormatBool(x))
	case nil:
		w.b.WriteString("null")
	}
	return true
}
