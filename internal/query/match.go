package query

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
)

// Match evaluates a filter tree against an in-memory event. It mirrors
// the SQL compiler's semantics (PRD §7.3.4) so a row that lives in
// memory matches the same filter as it would after sealing. The
// matcher is the live-tail equivalent of the executor's SQL pass.
//
// An empty/nil node matches every event (the live-tail server rejects
// empty subscriptions before they reach here).
func Match(n Node, ev ingest.Event) bool {
	return MatchWith(n, ev, promote.Snapshot{})
}

// MatchWith is Match with promoted attribute fields: a leaf on a
// promoted number or bool field compares typed values the way
// CompileWith does, so live tail matches the rows search returns.
func MatchWith(n Node, ev ingest.Event, promoted promote.Snapshot) bool {
	if n == nil {
		return true
	}
	switch x := n.(type) {
	case Group:
		return matchGroup(x, ev, promoted)
	case preparedSearch:
		return x.q.Match(ev)
	case Leaf:
		if x.Op == OpSearch {
			s, _ := x.Value.(string)
			return MatchSearch(s, ev)
		}
		// neq and not_in are the complement of eq and in, as the
		// compiler has them: a row without the field matches.
		if pos, ok := positiveOp(x.Op); ok {
			x.Op = pos
			return !MatchWith(x, ev, promoted)
		}
		if f, ok := promoted.Lookup(x.Field); ok && f.Type != promote.TypeString {
			return matchTyped(x, f, ev)
		}
		return matchLeaf(x, ev)
	default:
		return false
	}
}

// MatchSearch implements the free-text predicate (PRD §7.3.2 top-level
// search, #321): every term of search (SearchTerms) is in `message` or
// in the rest of the line (the whole line for an event that is not
// split, #143), case-insensitively, which is the text SQL reads for a
// stored row. A search with no terms matches everything.
// It reads plain terms in place, so it allocates nothing unless a term
// holds an escape or a wildcard; a live tail prepares the search once
// instead (PrepareSearch).
func MatchSearch(search string, ev ingest.Event) bool {
	for i := 0; ; {
		t, next, ok := nextSearchTerm(search, i)
		if !ok {
			return true
		}
		if t.Wildcard {
			p := prepareSearchTerm(t)
			if !p.in(ev.Message) && !p.inRest(&ev) {
				return false
			}
		} else if !containsFold(ev.Message, t.Text) && !plainInRest(&ev, t.Text) {
			return false
		}
		i = next
	}
}

// plainInRest is searchTerm.inRest for a plain term that is not
// prepared.
func plainInRest(ev *ingest.Event, text string) bool {
	if !containsFold(ev.Rest, text) {
		return false
	}
	at := int(ev.MessageAt)
	if at <= 0 || at >= len(ev.Rest) || !textStraddles(text) {
		return true
	}
	return containsFold(ev.Rest[:at], text) || containsFold(ev.Rest[at:], text)
}

func matchGroup(g Group, ev ingest.Event, promoted promote.Snapshot) bool {
	if len(g.Children) == 0 {
		return true
	}
	result := g.Op != OpOr // AND starts true; OR starts false
	for _, c := range g.Children {
		ok := MatchWith(c, ev, promoted)
		if g.Op == OpOr {
			result = result || ok
			if result {
				break
			}
		} else {
			result = result && ok
			if !result {
				break
			}
		}
	}
	if g.Not {
		return !result
	}
	return result
}

func matchLeaf(l Leaf, ev ingest.Event) bool {
	isAttr := strings.HasPrefix(l.Field, AttributePrefix)
	if !isAttr && !CoreColumns[l.Field] {
		return false
	}
	switch l.Op {
	case OpExists:
		return fieldExists(l.Field, isAttr, ev)
	case OpEq:
		return matchEq(l, isAttr, ev)
	case OpIn:
		return matchIn(l, isAttr, ev)
	case OpContains:
		return matchSubstring(l, isAttr, ev, true)
	case OpStartsWith:
		return matchSubstring(l, isAttr, ev, false)
	case OpGt, OpLt, OpGte, OpLte:
		return matchRange(l, isAttr, ev)
	}
	return false
}

func fieldExists(field string, isAttr bool, ev ingest.Event) bool {
	if !isAttr {
		v, present := coreFieldValue(field, ev)
		_ = v
		return present
	}
	path := field[len(AttributePrefix):]
	_, present := attrValue(path, ev.Attributes)
	return present
}

func matchEq(l Leaf, isAttr bool, ev ingest.Event) bool {
	got, present := fieldString(l.Field, isAttr, ev)
	want, isNil := leafText(l.Value)
	if isNil {
		// IS NULL semantics.
		return !present
	}
	if !present {
		return false
	}
	if shouldLower(l) {
		return equalFold(got, want)
	}
	return got == want
}

func matchIn(l Leaf, isAttr bool, ev ingest.Event) bool {
	arr, ok := l.Value.([]any)
	if !ok {
		return false
	}
	got, present := fieldString(l.Field, isAttr, ev)
	matched := false
	hasNull := false
	for _, v := range arr {
		right, isNil := leafText(v)
		if isNil {
			hasNull = true
			continue
		}
		if !present {
			continue
		}
		if (shouldLower(l) && equalFold(got, right)) || (!shouldLower(l) && got == right) {
			matched = true
			break
		}
	}
	return matched || (hasNull && !present)
}

func matchSubstring(l Leaf, isAttr bool, ev ingest.Event, anywhere bool) bool {
	got, present := fieldString(l.Field, isAttr, ev)
	if !present {
		return false
	}
	needle, isNil := leafText(l.Value)
	if isNil {
		return false
	}
	switch {
	case shouldLower(l) && anywhere:
		return containsFold(got, needle)
	case shouldLower(l):
		return hasPrefixFold(got, needle)
	case anywhere:
		return strings.Contains(got, needle)
	}
	return strings.HasPrefix(got, needle)
}

// leafText is a leaf value as the text it is compared as, and whether
// it is null. A string is used as it is: putting it back in an
// interface, as scalarValue does, would allocate on every live event.
func leafText(v any) (string, bool) {
	if s, ok := v.(string); ok {
		return s, false
	}
	val, isNil, _ := scalarValue(v)
	return scalarString(val), isNil
}

func matchRange(l Leaf, isAttr bool, ev ingest.Event) bool {
	val, isNil, _ := scalarValue(l.Value)
	if isNil {
		return false
	}

	// Timestamp is comparable as time.Time.
	if !isAttr && l.Field == "timestamp" {
		wantTime, ok := parseTimeValue(val)
		if !ok {
			return false
		}
		return compareTimes(l.Op, ev.Timestamp, wantTime)
	}

	got, present := fieldString(l.Field, isAttr, ev)
	if !present {
		return false
	}
	if isAttr {
		// A numeric filter value compares numbers, as the compiler's
		// TRY_CAST does; a stored value that is not a number doesn't
		// match (PRD §7.3.4).
		if b, ok := toFloat(val); ok {
			a, ok := toFloat(got)
			return ok && compareNumbers(l.Op, a, b)
		}
	}
	want := scalarString(val)
	return compareStrings(l.Op, got, want)
}

// matchTyped mirrors compiler.typedLeaf for a number or bool promoted
// field: the event's value is coerced with promote.CoerceText, the
// filter value with promote.CoerceValue, and either failing to coerce
// is a non-match.
func matchTyped(l Leaf, f promote.Field, ev ingest.Event) bool {
	switch l.Op {
	case OpContains:
		return matchSubstring(l, true, ev, true)
	case OpStartsWith:
		return matchSubstring(l, true, ev, false)
	}
	if f.Type != promote.TypeNumber {
		switch l.Op {
		case OpGt, OpLt, OpGte, OpLte:
			return matchRange(l, true, ev)
		}
	}
	var got any
	present := false
	if text, ok := fieldString(l.Field, true, ev); ok {
		got, present = promote.CoerceText(text, f.Type)
	}
	switch l.Op {
	case OpExists:
		return present
	case OpGt, OpLt, OpGte, OpLte:
		v, isNil, _ := scalarValue(l.Value)
		if isNil || !present {
			return false
		}
		want, ok := promote.CoerceValue(v, f.Type)
		if !ok {
			return false
		}
		return compareNumbers(l.Op, got.(float64), want.(float64))
	case OpEq:
		v, isNil, _ := scalarValue(l.Value)
		if isNil {
			return !present
		}
		want, ok := promote.CoerceValue(v, f.Type)
		if !ok || !present {
			return false
		}
		return got == want
	case OpIn:
		arr, ok := l.Value.([]any)
		if !ok {
			return false
		}
		hasNull, anyEqual := false, false
		for _, v := range arr {
			s, isNil, _ := scalarValue(v)
			if isNil {
				hasNull = true
				continue
			}
			if want, ok := promote.CoerceValue(s, f.Type); ok && present && got == want {
				anyEqual = true
			}
		}
		return anyEqual || (hasNull && !present)
	}
	return false
}

func compareNumbers(op Op, a, b float64) bool {
	switch op {
	case OpGt:
		return a > b
	case OpLt:
		return a < b
	case OpGte:
		return a >= b
	case OpLte:
		return a <= b
	}
	return false
}

func compareStrings(op Op, a, b string) bool {
	switch op {
	case OpGt:
		return a > b
	case OpLt:
		return a < b
	case OpGte:
		return a >= b
	case OpLte:
		return a <= b
	}
	return false
}

func compareTimes(op Op, a, b time.Time) bool {
	switch op {
	case OpGt:
		return a.After(b)
	case OpLt:
		return a.Before(b)
	case OpGte:
		return !a.Before(b)
	case OpLte:
		return !a.After(b)
	}
	return false
}

// coreFieldValue returns the field's string representation and whether
// it is present (non-empty / non-zero).
func coreFieldValue(field string, ev ingest.Event) (string, bool) {
	switch field {
	case "timestamp":
		if ev.Timestamp.IsZero() {
			return "", false
		}
		return ev.Timestamp.UTC().Format(time.RFC3339Nano), true
	case "service":
		return ev.Service, ev.Service != ""
	case "level":
		return ev.Level, ev.Level != ""
	case "message":
		return ev.Message, ev.Message != ""
	case "host":
		return ev.Host, ev.Host != ""
	case "source":
		return ev.Source, ev.Source != ""
	case "raw":
		// The line as it was sent, as SQL compares it (lineLeaf).
		line := ev.RawLine()
		return line, line != ""
	}
	return "", false
}

func attrValue(path string, attrs map[string]any) (any, bool) {
	if len(attrs) == 0 || path == "" {
		return nil, false
	}
	// Walks the path (fieldpath syntax, #224) without splitting it, so
	// matching a live event allocates nothing (#142): a key with escapes
	// is unescaped into buf and looked up with m[string(buf[:n])] right
	// in the index expression, which Go does not allocate for.
	var buf [64]byte
	var cur any = attrs
	for rest := path; ; {
		key, n, escaped, next, more := fieldpath.Next(rest, &buf)
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		var v any
		if escaped {
			v, ok = m[string(buf[:n])]
		} else {
			v, ok = m[key]
		}
		if !ok {
			return nil, false
		}
		cur = v
		if !more {
			break
		}
		rest = next
	}
	return cur, cur != nil
}

func fieldString(field string, isAttr bool, ev ingest.Event) (string, bool) {
	if !isAttr {
		return coreFieldValue(field, ev)
	}
	v, ok := attrValue(field[len(AttributePrefix):], ev.Attributes)
	if !ok {
		return "", false
	}
	return scalarToString(v)
}

func scalarToString(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", false
	case string:
		return x, true
	case bool:
		if x {
			return "true", true
		}
		return "false", true
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10), true
		}
		return strconv.FormatFloat(x, 'f', -1, 64), true
	case int:
		return strconv.FormatInt(int64(x), 10), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case json.Number:
		return x.String(), true
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return "", false
		}
		return string(b), true
	}
}

// scalarString formats a scalar (already passed through scalarValue) as
// a string for comparison. Mirrors the way the SQL compiler binds args:
// numbers, bools, and strings end up textual on the comparison side.
func scalarString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case bool:
		if x {
			return "true"
		}
		return "false"
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return fmt.Sprintf("%v", x)
	}
}

func parseTimeValue(v any) (time.Time, bool) {
	switch x := v.(type) {
	case time.Time:
		return x, true
	case string:
		if t, err := time.Parse(time.RFC3339Nano, x); err == nil {
			return t, true
		}
		if t, err := time.Parse(time.RFC3339, x); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}
