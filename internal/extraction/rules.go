// Package extraction holds each source's extraction rules: the config's
// and the ones set from the Sources tab or the API (#159). It merges
// them per field, builds one ingest.Extractor per source when the
// config or the rules change, and hands the set to the ingest token
// registry, which publishes extractors and tokens together. Ingest
// never calls into this package.
package extraction

import (
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/fieldpath"
)

// Fields are the core fields a source extracts, in display order.
var Fields = []string{"timestamp", "level", "message", "service", "host"}

// Limits on a UI rule.
const (
	MaxPaths   = 16  // paths per field
	MaxPathLen = 256 // characters per path
)

// Keep is how many saved versions of a source are shown and can be
// restored. One more row is stored, only so the oldest shown version
// has a version before it to compare with.
const Keep = 10

// Where a field's paths in effect come from.
const (
	OriginConfig  = "config"  // the config sets the field; read-only
	OriginUI      = "ui"      // a rule saved from the UI or the API
	OriginDefault = "default" // the built-in `default` source's paths
	OriginNone    = "none"    // nothing sets it
)

// KnownField reports whether name is one of Fields.
func KnownField(name string) bool { return slices.Contains(Fields, name) }

// FieldError is one thing wrong with a rule set. Index is the path's
// position in its field, or -1 for the field as a whole.
type FieldError struct {
	Field   string `json:"field"`
	Index   int    `json:"index"`
	Message string `json:"message"`
}

// pathError is why a path can't be saved, or "".
func pathError(path string) string {
	if n := utf8.RuneCountInString(path); n > MaxPathLen {
		return fmt.Sprintf("The path is %d characters long; the limit is %d.", n, MaxPathLen)
	}
	if _, err := fieldpath.Parse(path); err != nil {
		if fe, ok := err.(*fieldpath.Error); ok {
			return upperFirst(fe.Msg) + "."
		}
		return upperFirst(err.Error()) + "."
	}
	return ""
}

func upperFirst(s string) string {
	if s == "" {
		return s
	}
	r, n := utf8.DecodeRuneInString(s)
	if r >= 'a' && r <= 'z' {
		return string(r-'a'+'A') + s[n:]
	}
	return s
}

// Validate checks a UI rule set: field names, the number of paths, each
// path's length and syntax (the config's parser), and repeats within a
// field. An empty list is valid: the field then always takes its
// fallback. Errors come out in Fields order, then by index.
func Validate(fields map[string][]string) []FieldError {
	var errs []FieldError
	names := make([]string, 0, len(fields))
	for name := range fields {
		if !KnownField(name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		errs = append(errs, FieldError{Field: name, Index: -1, Message: fmt.Sprintf("%q is not a field. The fields are timestamp, level, message, service and host.", name)})
	}
	for _, name := range Fields {
		paths, ok := fields[name]
		if !ok {
			continue
		}
		if len(paths) > MaxPaths {
			errs = append(errs, FieldError{Field: name, Index: -1, Message: fmt.Sprintf("A field can have at most %d paths; this one has %d.", MaxPaths, len(paths))})
		}
		parsed := make([]fieldpath.Path, len(paths))
		for i, p := range paths {
			if msg := pathError(p); msg != "" {
				errs = append(errs, FieldError{Field: name, Index: i, Message: msg})
				continue
			}
			parsed[i], _ = fieldpath.Parse(p)
			for j := 0; j < i; j++ {
				if parsed[j] != nil && parsed[j].Equal(parsed[i]) {
					errs = append(errs, FieldError{Field: name, Index: i, Message: fmt.Sprintf("This path is already in %s (path %d).", name, j+1)})
					break
				}
			}
		}
	}
	return errs
}

// EffPath is one path in effect, with its position in the stored list
// it came from. The two differ when a stored UI path no longer
// validates and is left out.
type EffPath struct {
	Path   string
	Stored int
}

// Base is what a source's rules are merged from, apart from the UI set:
// the fields its config sets and, for the built-in `default` source,
// the built-in paths.
type Base struct {
	Source string
	// Config holds the fields the config sets; a key with an empty list
	// counts. Nil for the built-in source.
	Config map[string][]string
	// Defaults holds the built-in source's paths; nil otherwise.
	Defaults map[string][]string
	// ConfigOrigin is "file" or "sources_json".
	ConfigOrigin string
}

// ConfigSets reports whether the config sets the field.
func (b Base) ConfigSets(field string) bool {
	_, ok := b.Config[field]
	return ok
}

// Effective merges a UI rule set over the base, per field: the config's
// list when the config has the field, else the UI rule, else the
// built-in list, else nothing. UI paths that don't validate are left
// out, so the indexes of the result are the ones an Extractor built
// from Spec uses.
func (b Base) Effective(ui map[string][]string) (paths map[string][]EffPath, origins map[string]string) {
	paths = map[string][]EffPath{}
	origins = map[string]string{}
	for _, f := range Fields {
		if list, ok := b.Config[f]; ok {
			origins[f] = OriginConfig
			paths[f] = allPaths(list)
			continue
		}
		if list, ok := ui[f]; ok {
			origins[f] = OriginUI
			eff := []EffPath{}
			for i, p := range list {
				if pathError(p) == "" {
					eff = append(eff, EffPath{Path: p, Stored: i})
				}
			}
			paths[f] = eff
			continue
		}
		if list, ok := b.Defaults[f]; ok {
			origins[f] = OriginDefault
			paths[f] = allPaths(list)
			continue
		}
		origins[f] = OriginNone
	}
	return paths, origins
}

func allPaths(list []string) []EffPath {
	out := make([]EffPath, len(list))
	for i, p := range list {
		out[i] = EffPath{Path: p, Stored: i}
	}
	return out
}

// Spec is the extract map an Extractor is built from.
func Spec(paths map[string][]EffPath) map[string][]string {
	out := make(map[string][]string, len(paths))
	for f, list := range paths {
		ps := make([]string, len(list))
		for i, p := range list {
			ps[i] = p.Path
		}
		out[f] = ps
	}
	return out
}

// cloneFields copies a rule set.
func cloneFields(in map[string][]string) map[string][]string {
	out := make(map[string][]string, len(in))
	for k, v := range in {
		out[k] = append([]string{}, v...)
	}
	return out
}

// equalFields reports whether two rule sets hold the same fields with
// the same paths as written.
func equalFields(a, b map[string][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		w, ok := b[k]
		if !ok || !slices.Equal(v, w) {
			return false
		}
	}
	return true
}
