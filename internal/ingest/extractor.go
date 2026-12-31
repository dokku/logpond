package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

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
	return e.extract(line, nil)
}

// Fallbacks a Trace names.
const (
	FallbackIngestTime = "ingest_time" // timestamp: the time of the request
	FallbackInfo       = "info"        // level
	FallbackEmpty      = "empty"       // message, service, host
)

// FieldTrace says where one field's value came from: the position of
// the candidate that matched among the extractor's parsed candidates,
// or -1 and the fallback taken.
type FieldTrace struct {
	Index    int
	Fallback string
}

// Trace is what ExtractTrace reports next to the Event (#159).
type Trace struct {
	Timestamp, Level, Message, Service, Host FieldTrace
}

// Field returns the trace of one of the five fields by name.
func (t *Trace) Field(name string) FieldTrace {
	switch name {
	case "timestamp":
		return t.Timestamp
	case "level":
		return t.Level
	case "message":
		return t.Message
	case "service":
		return t.Service
	case "host":
		return t.Host
	}
	return FieldTrace{Index: -1}
}

// ExtractTrace is Extract, and also reports which candidate gave each
// field. It runs the same code as Extract, so the two can't disagree.
// The rules preview uses it; ingest calls Extract.
func (e *Extractor) ExtractTrace(line []byte) (Event, Trace, error) {
	miss := func(fb string) FieldTrace { return FieldTrace{Index: -1, Fallback: fb} }
	tr := Trace{Timestamp: miss(FallbackIngestTime), Level: miss(FallbackInfo),
		Message: miss(FallbackEmpty), Service: miss(FallbackEmpty), Host: miss(FallbackEmpty)}
	ev, err := e.extract(line, &tr)
	return ev, tr, err
}

// extract is the one body behind Extract and ExtractTrace. tr is nil
// for Extract.
func (e *Extractor) extract(line []byte, tr *Trace) (Event, error) {
	var obj map[string]any
	// Decode straight from the line: converting it to a string first
	// would copy every line once more than the Rest copy below. The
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
	// The stored line is set last: a split event never needs the whole
	// line as a string of its own.
	ev := Event{Source: e.Source.Name}

	ts, tsPath, tsAt, tsOK, tsOutOfRange := e.resolveTimestamp(obj)
	if tsOK {
		ev.Timestamp = ts
		removePath(attrs, tsPath)
		if tr != nil {
			tr.Timestamp = FieldTrace{Index: tsAt}
		}
	} else {
		// The candidates stay in the attributes, so a value out of
		// range is kept as it was sent (#324).
		ev.Timestamp = e.now().UTC()
		attrs["logpond_timestamp_fallback"] = true
		if tsOutOfRange {
			attrs[TimestampOutOfRangeAttribute] = true
		}
	}

	lvl, lvlPath, lvlAt, lvlOK, lvlOriginal, lvlUnrecognized := e.resolveLevel(obj)
	if lvlOK {
		ev.Level = lvl
		removePath(attrs, lvlPath)
		if tr != nil {
			tr.Level = FieldTrace{Index: lvlAt}
		}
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

	if msg, path, at, ok := e.resolveMessage(obj); ok {
		ev.Message = msg
		// The message is stored once (#143): cut out of the line when
		// the line holds it as a string in the canonical encoding. The
		// rules preview (tr) shows the line and needs no split.
		if tr == nil {
			if v, _ := lookup(obj, path); isJSONString(v) {
				// splitLine only reads the line and builds the rest
				// in memory of its own, so a valid line is read in
				// place, without a copy that would be dropped at once.
				stored := ""
				if utf8.Valid(line) {
					stored = unsafe.String(unsafe.SliceData(line), len(line))
				} else {
					stored = validUTF8(line)
				}
				if rest, at, ok := splitLine(stored, msg, path); ok {
					ev.Rest, ev.MessageAt = rest, int32(at)
				}
			}
		}
		removePath(attrs, path)
		if tr != nil {
			tr.Message = FieldTrace{Index: at}
		}
	}
	if svc, path, at, ok := e.resolveString(obj, "service"); ok {
		ev.Service = svc
		removePath(attrs, path)
		if tr != nil {
			tr.Service = FieldTrace{Index: at}
		}
	}
	if host, path, at, ok := e.resolveString(obj, "host"); ok {
		ev.Host = host
		removePath(attrs, path)
		if tr != nil {
			tr.Host = FieldTrace{Index: at}
		}
	}

	ev.Attributes = attrs
	if !ev.IsSplit() {
		ev.Rest = validUTF8(line)
	}
	return ev, nil
}

func (e *Extractor) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

// TimestampOutOfRangeAttribute marks an event whose timestamp candidate
// was a number outside the range a segment can store, so it fell back to
// the ingest time (#324).
const TimestampOutOfRangeAttribute = "logpond_timestamp_out_of_range"

// resolveTimestamp returns the first candidate that is a timestamp and
// its position among the candidates. outOfRange reports that none was,
// and at least one was a number outside the range a segment can store.
func (e *Extractor) resolveTimestamp(obj map[string]any) (t time.Time, path fieldpath.Path, at int, ok, outOfRange bool) {
	for i, p := range e.candidates("timestamp") {
		v, found := lookup(obj, p)
		if !found || v == nil {
			continue
		}
		ts, res := coerceTimestamp(v)
		switch res {
		case tsOK:
			return ts, p, i, true, false
		case tsOutOfRange:
			outOfRange = true
		}
	}
	return time.Time{}, nil, -1, false, outOfRange
}

// tsResult is what coerceTimestamp made of a value.
type tsResult int

const (
	tsNotTimestamp tsResult = iota
	tsOK
	tsOutOfRange
)

// coerceTimestamp accepts an RFC 3339 string or a Unix timestamp number
// in seconds, milliseconds, microseconds or nanoseconds, told apart by
// magnitude (unixUnit). A number whose time a segment cannot store is
// tsOutOfRange.
func coerceTimestamp(v any) (time.Time, tsResult) {
	switch x := v.(type) {
	case string:
		if t, err := time.Parse(time.RFC3339Nano, x); err == nil {
			return storable(t.UTC())
		}
		if t, err := time.Parse(time.RFC3339, x); err == nil {
			return storable(t.UTC())
		}
		return time.Time{}, tsNotTimestamp
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return storable(unixToTime(i))
		}
		if f, err := x.Float64(); err == nil {
			return floatToTime(f)
		}
		// Past float64's range: out of range for any unit.
		return time.Time{}, tsOutOfRange
	case float64:
		return floatToTime(x)
	case int64:
		return storable(unixToTime(x))
	case int:
		return storable(unixToTime(int64(x)))
	}
	return time.Time{}, tsNotTimestamp
}

// Numeric timestamps are read by magnitude (#324): below 1e12 they are
// seconds, below 1e15 milliseconds, below 1e18 microseconds, and from
// 1e18 nanoseconds, all by absolute value. This is Logpond's own rule.
// Seconds are read right from about 29,700 BC to 33,658 AD. The finer
// units are read right only for dates from 2001-09-09 (each threshold)
// on and from 1938-04-24 back: milliseconds and microseconds up to
// 33,658 AD and back to about 29,700 BC, nanoseconds up to 2262 and back
// to 1677. A finer-unit timestamp for a date between 1938-04-24 and
// 2001-09-09 falls below its threshold and is read as the next coarser
// unit.
const (
	unixMillisFrom = 1e12
	unixMicrosFrom = 1e15
	unixNanosFrom  = 1e18
)

// unixUnit is the unit of a Unix timestamp whose absolute value is a.
// It compares integers, so a value just under a threshold is never
// rounded up to it.
func unixUnit(a uint64) time.Duration {
	switch {
	case a < unixMillisFrom:
		return time.Second
	case a < unixMicrosFrom:
		return time.Millisecond
	case a < unixNanosFrom:
		return time.Microsecond
	}
	return time.Nanosecond
}

// unixToTime reads an integer Unix timestamp in the unit its magnitude
// gives.
func unixToTime(n int64) time.Time {
	switch unixUnit(absInt64(n)) {
	case time.Second:
		return time.Unix(n, 0).UTC()
	case time.Millisecond:
		return time.UnixMilli(n).UTC()
	case time.Microsecond:
		return time.UnixMicro(n).UTC()
	}
	return time.Unix(0, n).UTC()
}

// absInt64 is |n|, math.MinInt64 included.
func absInt64(n int64) uint64 {
	if n < 0 {
		return -uint64(n)
	}
	return uint64(n)
}

// floatToTime reads a fractional Unix timestamp in the unit its
// magnitude gives, keeping the fraction (to float64's precision). A value
// past int64 is out of range in every unit.
func floatToTime(f float64) (time.Time, tsResult) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return time.Time{}, tsOutOfRange
	}
	whole, frac := math.Modf(f)
	if whole >= math.MaxInt64 || whole < math.MinInt64 {
		return time.Time{}, tsOutOfRange
	}
	n := int64(whole)
	unit := unixUnit(absInt64(n))
	// The fraction is rounded to the microsecond, the precision a segment
	// stores: float64 cannot hold most decimal fractions exactly, and
	// 1715524321.123 would otherwise come out as .122999906 and be stored
	// as .122999.
	d := time.Duration(math.Round(frac*float64(unit)/float64(time.Microsecond))) * time.Microsecond
	t := unixToTime(n).Add(d)
	return storable(t)
}

// DuckDB's TIMESTAMP holds years 290308 BC to 294247 AD; an event
// outside that range fails its whole batch, so it falls back to the
// ingest time instead (#324). Go counts 1 BC as year 0.
const (
	minStorableYear = -290307
	maxStorableYear = 294246
)

// Storable reports whether a segment can store t as an event's
// timestamp.
func Storable(t time.Time) bool {
	y := t.Year()
	return y >= minStorableYear && y <= maxStorableYear
}

func storable(t time.Time) (time.Time, tsResult) {
	if !Storable(t) {
		return time.Time{}, tsOutOfRange
	}
	return t, tsOK
}

func (e *Extractor) resolveLevel(obj map[string]any) (norm string, path fieldpath.Path, at int, ok bool, original, unrecognized string) {
	for i, p := range e.candidates("level") {
		v, found := lookup(obj, p)
		if !found || v == nil {
			continue
		}
		switch x := v.(type) {
		case string:
			n, orig, unk := normalizeLevelString(x)
			return n, p, i, true, orig, unk
		case json.Number:
			if n64, err := x.Int64(); err == nil {
				n, orig, unk := normalizeLevelString(strconv.FormatInt(n64, 10))
				return n, p, i, true, orig, unk
			}
		case float64:
			n, orig, unk := normalizeLevelString(strconv.FormatInt(int64(x), 10))
			return n, p, i, true, orig, unk
		case bool, []any, map[string]any:
			continue
		}
	}
	return "", nil, -1, false, "", ""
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

func (e *Extractor) resolveMessage(obj map[string]any) (string, fieldpath.Path, int, bool) {
	for i, p := range e.candidates("message") {
		v, ok := lookup(obj, p)
		if !ok || v == nil {
			continue
		}
		switch x := v.(type) {
		case string:
			return x, p, i, true
		case json.Number:
			return x.String(), p, i, true
		case bool:
			return strconv.FormatBool(x), p, i, true
		case float64:
			return strconv.FormatFloat(x, 'g', -1, 64), p, i, true
		default:
			b, err := json.Marshal(v)
			if err == nil {
				return string(b), p, i, true
			}
		}
	}
	return "", nil, -1, false
}

func (e *Extractor) resolveString(obj map[string]any, field string) (string, fieldpath.Path, int, bool) {
	for i, p := range e.candidates(field) {
		v, ok := lookup(obj, p)
		if !ok || v == nil {
			continue
		}
		if s, ok := v.(string); ok && s != "" {
			return s, p, i, true
		}
	}
	return "", nil, -1, false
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

func isJSONString(v any) bool {
	_, ok := v.(string)
	return ok
}
