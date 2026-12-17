package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/fieldpath"
)

// SourceSpec describes how a single ingest source maps raw JSON fields
// onto the normalized Event columns. It mirrors config.Source but stays
// independent so the ingest package has no dependency on config.
type SourceSpec struct {
	Name    string
	Extract map[string][]string // field name -> ordered candidate JSON paths
}

// Extractor turns a single decoded JSON object into a normalized Event
// per PRD §7.1.
type Extractor struct {
	Source SourceSpec
	// Now returns the ingest-time timestamp. Override in tests for
	// deterministic fallbacks.
	Now func() time.Time

	// paths holds Source.Extract parsed once by NewExtractor. It is
	// written before the Extractor is shared and only read afterwards.
	// An Extractor built as a struct literal leaves it nil and parses
	// its candidates on every call instead, so it never writes shared
	// state either.
	paths map[string][]fieldpath.Path
}

// NewExtractor returns an Extractor configured for source.
func NewExtractor(source SourceSpec) *Extractor {
	paths := make(map[string][]fieldpath.Path, len(source.Extract))
	for field, candidates := range source.Extract {
		paths[field] = parseCandidates(candidates)
	}
	return &Extractor{Source: source, Now: time.Now, paths: paths}
}

// parseCandidates parses each candidate path, dropping any that do not
// parse; config validation rejects those before an Extractor is built.
func parseCandidates(candidates []string) []fieldpath.Path {
	out := make([]fieldpath.Path, 0, len(candidates))
	for _, c := range candidates {
		if p, err := fieldpath.Parse(c); err == nil {
			out = append(out, p)
		}
	}
	return out
}

// candidates returns the parsed candidate paths for field.
func (e *Extractor) candidates(field string) []fieldpath.Path {
	if e.paths != nil {
		return e.paths[field]
	}
	return parseCandidates(e.Source.Extract[field])
}

// ErrInvalidJSON signals that the input was not a JSON object. The
// handler counts these in the "skipped" total.
var ErrInvalidJSON = errors.New("not a JSON object")

// Extract parses line into an Event. If line is not a JSON object the
// returned error is ErrInvalidJSON.
func (e *Extractor) Extract(line []byte) (Event, error) {
	var obj map[string]any
	// Decode straight from the line: converting it to a string first
	// would copy every line once more than the Raw copy below. The
	// decoder (not json.Unmarshal) keeps UseNumber and the existing
	// tolerance for anything after the first value.
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return Event{}, ErrInvalidJSON
	}
	if obj == nil {
		return Event{}, ErrInvalidJSON
	}

	// Clone obj into a mutable attributes map. Extracted fields are
	// removed from it before attaching to the Event. The clone is
	// shallow: removing a nested key also removes it from obj, so a
	// later field whose candidate is the same nested key misses it.
	attrs := make(map[string]any, len(obj))
	for k, v := range obj {
		attrs[k] = v
	}

	// The decoder has already replaced invalid UTF-8 in every decoded
	// string, keys included, with U+FFFD; the raw line gets the same
	// replacement, or its one bad byte would fail the whole batch it is
	// stored in (#323).
	ev := Event{
		Source: e.Source.Name,
		Raw:    validUTF8(line),
	}

	ts, tsPath, tsOK := e.resolveTimestamp(obj)
	if tsOK {
		ev.Timestamp = ts
		removePath(attrs, tsPath)
	} else {
		ev.Timestamp = e.now().UTC()
		attrs["logpond_timestamp_fallback"] = true
	}

	lvl, lvlPath, lvlOK, lvlOriginal, lvlUnrecognized := e.resolveLevel(obj)
	if lvlOK {
		ev.Level = lvl
		removePath(attrs, lvlPath)
		if lvlOriginal != "" {
			attrs["logpond_level_original"] = lvlOriginal
		}
		if lvlUnrecognized != "" {
			attrs["logpond_level_unrecognized"] = lvlUnrecognized
		}
	} else {
		ev.Level = "info"
		attrs["logpond_level_fallback"] = true
	}

	if msg, path, ok := e.resolveMessage(obj); ok {
		ev.Message = msg
		removePath(attrs, path)
	}
	if svc, path, ok := e.resolveString(obj, "service"); ok {
		ev.Service = svc
		removePath(attrs, path)
	}
	if host, path, ok := e.resolveString(obj, "host"); ok {
		ev.Host = host
		removePath(attrs, path)
	}

	ev.Attributes = attrs
	return ev, nil
}

func (e *Extractor) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

func (e *Extractor) resolveTimestamp(obj map[string]any) (time.Time, fieldpath.Path, bool) {
	for _, path := range e.candidates("timestamp") {
		v, ok := lookup(obj, path)
		if !ok || v == nil {
			continue
		}
		if t, ok := coerceTimestamp(v); ok {
			return t, path, true
		}
	}
	return time.Time{}, nil, false
}

// coerceTimestamp accepts an RFC 3339 string, a Unix-seconds number, or
// a Unix-milliseconds number distinguished by magnitude.
func coerceTimestamp(v any) (time.Time, bool) {
	switch x := v.(type) {
	case string:
		if t, err := time.Parse(time.RFC3339Nano, x); err == nil {
			return t.UTC(), true
		}
		if t, err := time.Parse(time.RFC3339, x); err == nil {
			return t.UTC(), true
		}
		return time.Time{}, false
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return unixToTime(i), true
		}
		if f, err := x.Float64(); err == nil {
			return unixToTime(int64(f)), true
		}
		return time.Time{}, false
	case float64:
		return unixToTime(int64(x)), true
	case int64:
		return unixToTime(x), true
	case int:
		return unixToTime(int64(x)), true
	}
	return time.Time{}, false
}

// unixToTime distinguishes seconds vs. milliseconds by magnitude:
// values larger than 10^12 (i.e., year 33,658+ in seconds) are treated
// as milliseconds, matching PRD §7.1.
func unixToTime(n int64) time.Time {
	if n >= 1_000_000_000_000 {
		return time.UnixMilli(n).UTC()
	}
	return time.Unix(n, 0).UTC()
}

func (e *Extractor) resolveLevel(obj map[string]any) (norm string, path fieldpath.Path, ok bool, original, unrecognized string) {
	for _, p := range e.candidates("level") {
		v, found := lookup(obj, p)
		if !found || v == nil {
			continue
		}
		switch x := v.(type) {
		case string:
			n, orig, unk := normalizeLevelString(x)
			return n, p, true, orig, unk
		case json.Number:
			if i, err := x.Int64(); err == nil {
				n, orig, unk := normalizeLevelString(strconv.FormatInt(i, 10))
				return n, p, true, orig, unk
			}
		case float64:
			n, orig, unk := normalizeLevelString(strconv.FormatInt(int64(x), 10))
			return n, p, true, orig, unk
		case bool, []any, map[string]any:
			continue
		}
	}
	return "", nil, false, "", ""
}

// levelMap holds the level words and the syslog severities (RFC 5424
// section 6.2.1, where 0 is the most severe) that normalize to the four
// canonical levels. Integers outside 0-7 miss the table and are kept in
// logpond_level_unrecognized.
var levelMap = map[string]string{
	"trace":       "debug",
	"debug":       "debug",
	"dbg":         "debug",
	"info":        "info",
	"information": "info",
	"notice":      "info",
	"warn":        "warn",
	"warning":     "warn",
	"error":       "error",
	"err":         "error",
	"critical":    "error",
	"crit":        "error",
	"fatal":       "error",
	"emerg":       "error",
	"alert":       "error",
	"panic":       "error",
	"0":           "error", // emergency
	"1":           "error", // alert
	"2":           "error", // critical
	"3":           "error", // error
	"4":           "warn",  // warning
	"5":           "info",  // notice
	"6":           "info",  // informational
	"7":           "debug", // debug
}

// normalizeLevelString maps a raw level token to one of the four
// canonical values. The second return value carries the original token
// when normalization changed it; the third holds the original token
// when no entry in the table matched (the operator's escape hatch).
func normalizeLevelString(raw string) (norm, original, unrecognized string) {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)
	if n, ok := levelMap[lower]; ok {
		if n != trimmed {
			return n, trimmed, ""
		}
		return n, "", ""
	}
	return "info", "", trimmed
}

func (e *Extractor) resolveMessage(obj map[string]any) (string, fieldpath.Path, bool) {
	for _, p := range e.candidates("message") {
		v, ok := lookup(obj, p)
		if !ok || v == nil {
			continue
		}
		switch x := v.(type) {
		case string:
			return x, p, true
		case json.Number:
			return x.String(), p, true
		case bool:
			return strconv.FormatBool(x), p, true
		case float64:
			return strconv.FormatFloat(x, 'g', -1, 64), p, true
		default:
			b, err := json.Marshal(v)
			if err == nil {
				return string(b), p, true
			}
		}
	}
	return "", nil, false
}

func (e *Extractor) resolveString(obj map[string]any, field string) (string, fieldpath.Path, bool) {
	for _, p := range e.candidates(field) {
		v, ok := lookup(obj, p)
		if !ok || v == nil {
			continue
		}
		if s, ok := v.(string); ok && s != "" {
			return s, p, true
		}
	}
	return "", nil, false
}

// lookup resolves a parsed path against an object. Bare segments of
// digits index into arrays; quoted segments are always object keys.
func lookup(obj map[string]any, path fieldpath.Path) (any, bool) {
	if len(path) == 0 {
		return nil, false
	}
	var cur any = obj
	for _, seg := range path {
		switch x := cur.(type) {
		case map[string]any:
			next, ok := x[seg.Key]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			if seg.Quoted {
				return nil, false
			}
			i, err := strconv.Atoi(seg.Key)
			if err != nil || i < 0 || i >= len(x) {
				return nil, false
			}
			cur = x[i]
		default:
			return nil, false
		}
	}
	return cur, true
}

// removePath deletes the leaf reachable via path from the attributes
// map. Intermediate empty maps are left in place; the extractor's job
// is to avoid duplicating an extracted scalar, not to garbage-collect
// the user's object structure. It does not walk into arrays, so a leaf
// reached through an array index stays in the attributes.
func removePath(attrs map[string]any, path fieldpath.Path) {
	if len(path) == 0 {
		return
	}
	cur := any(attrs)
	for _, seg := range path[:len(path)-1] {
		m, ok := cur.(map[string]any)
		if !ok {
			return
		}
		next, ok := m[seg.Key]
		if !ok {
			return
		}
		cur = next
	}
	if m, ok := cur.(map[string]any); ok {
		delete(m, path[len(path)-1].Key)
	}
}

// SourceFromConfig is a small adapter for callers that have a
// config.Source. Kept here so internal/api doesn't need to know the
// internal layout of an Extractor.
func SourceFromConfig(name string, extract map[string][]string) SourceSpec {
	return SourceSpec{Name: name, Extract: extract}
}
