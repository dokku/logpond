package query

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The checks a filter gets before it is compiled (#416): that each value
// has a type its field can be compared with, and that the statement it
// makes stays small enough to plan quickly.

const (
	// MaxBody caps the body of a query request, the UI's search form
	// included. A filter with MaxListValues values of 200 bytes fits.
	MaxBody = 1 << 20
	// MaxConditions is the most comparisons, groups and free-text words a
	// request's filter and search may hold together. Each is an expression
	// of its own in the statement, and DuckDB can't be stopped while it
	// plans one.
	MaxConditions = 1000
	// MaxListValues is the most values the lists of a request's filter may
	// hold together. A value of a list costs DuckDB less than a comparison,
	// but a list of 10,000 levels already takes longer than a second.
	MaxListValues = 5000
	// MaxSearchPatterns is the most bytes the regular expressions of a
	// request's free-text words may have together, in the search and the
	// search leaves. DuckDB builds each one for `message` and again for
	// the raw line, and can't be stopped while it does. A letter takes 4
	// bytes and a `?` or `*` about 20, so this is some 65,000 letters. One
	// word has MaxSearchPattern.
	MaxSearchPatterns = 256 << 10
)

// maxSortKeys is the most sort keys a request may have: one more would
// repeat a field, which can't change the order.
var maxSortKeys = len(SortableFields)

// ErrFilterTooLarge is wrapped by the error for a filter and search with
// more than MaxConditions, MaxListValues or MaxSearchPatterns (400
// filter_too_large).
var ErrFilterTooLarge = errors.New("filter_too_large")

// BodyTooLarge is the text of a request body over MaxBody. length is what
// it declared, -1 when it declared nothing.
func BodyTooLarge(length int64) string {
	if length < 0 {
		return fmt.Sprintf("the request body is larger than the %d bytes allowed", MaxBody)
	}
	return fmt.Sprintf("the request body has %d bytes, and at most %d are allowed", length, MaxBody)
}

// CheckNewFilter is every check of a filter and search that needs no
// database, for the callers that don't run them through the executor: a
// live tail subscription and a saved query. A value that is not a time
// is not refused, since only DuckDB knows which text is one.
func CheckNewFilter(n Node, search string) error {
	if n != nil {
		if err := Validate(n); err != nil {
			return err
		}
	}
	if err := checkFilterSize(n, search); err != nil {
		return err
	}
	return CheckFilterTypes(n)
}

// checkFilterSize refuses more than MaxConditions, MaxListValues or
// MaxSearchPatterns.
func checkFilterSize(n Node, search string) error {
	conditions, values := filterSize(n)
	conditions += countSearchTerms(search)
	if conditions > MaxConditions {
		return fmt.Errorf("%w: the filter has %d conditions, and at most %d are allowed; each comparison, group and free-text word is one, and an in list is one however many values it has",
			ErrFilterTooLarge, conditions, MaxConditions)
	}
	if values > MaxListValues {
		return fmt.Errorf("%w: the filter's lists have %d values, and at most %d are allowed", ErrFilterTooLarge, values, MaxListValues)
	}
	// Last, since the conditions bound the words to build patterns for.
	size := searchPatternSize(search)
	_ = walkSearchValues(n, func(s string) error {
		size += searchPatternSize(s)
		return nil
	})
	if size > MaxSearchPatterns {
		return fmt.Errorf("%w: the free-text words are too long together: %d bytes as search patterns, and at most %d are allowed; use fewer or shorter words, with fewer ? and *",
			ErrFilterTooLarge, size, MaxSearchPatterns)
	}
	return nil
}

// searchPatternSize is the bytes of the regular expressions search's
// terms run as, each counted once though two columns read it. A term
// that runs as contains() has none.
func searchPatternSize(search string) int {
	size := 0
	for _, t := range SearchTerms(search) {
		if s, pattern := searchTermSQL(t); s == searchRegexpSQL {
			size += len(pattern)
		}
	}
	return size
}

// filterSize counts what makes n's statement longer: its conditions (the
// groups, the leaves and the terms of a search leaf) and the values of
// its lists.
func filterSize(n Node) (conditions, values int) {
	switch x := n.(type) {
	case Group:
		conditions = 1
		for _, ch := range x.Children {
			c, v := filterSize(ch)
			conditions, values = conditions+c, values+v
		}
	case Leaf:
		conditions = 1
		if arr, ok := x.Value.([]any); ok {
			values = len(arr)
		}
		if s, ok := x.Value.(string); ok && x.Op == OpSearch {
			conditions = max(countSearchTerms(s), 1)
		}
	}
	return conditions, values
}

func countSearchTerms(search string) int {
	c := 0
	for i := 0; ; c++ {
		_, next, ok := nextSearchTerm(search, i)
		if !ok {
			return c
		}
		i = next
	}
}

// CheckFilterTypes refuses a leaf whose value has a type its field can't
// be compared with, which DuckDB would fail on or which could match no
// event. Everything else that compares leniently (PRD §7.3.4), such as a
// number with a text column by eq, is left alone. The error names the
// field. It must follow Validate.
func CheckFilterTypes(n Node) error {
	switch x := n.(type) {
	case Group:
		for _, c := range x.Children {
			if err := CheckFilterTypes(c); err != nil {
				return err
			}
		}
	case Leaf:
		return checkLeafTypes(x)
	}
	return nil
}

func checkLeafTypes(l Leaf) error {
	if l.Op == OpSearch || l.Op == OpExists {
		return nil
	}
	if l.Op == OpIn || l.Op == OpNotIn {
		arr, _ := l.Value.([]any)
		for i, v := range arr {
			if k := jsonKind(v); k == "an object" || k == "a list" {
				return fmt.Errorf("%s: value %d of the %s list is %s; a list takes text, numbers, true, false and null", l.Field, i+1, l.Op, k)
			}
			if l.Field == colTimestamp {
				if err := checkTimestampType(v); err != nil {
					return err
				}
			}
		}
		return nil
	}
	kind := jsonKind(l.Value)
	switch {
	case kind == "an object" || kind == "a list":
		return fmt.Errorf("%s: op %q takes one value, not %s", l.Field, l.Op, kind)
	case l.Field == colTimestamp:
		return checkTimestampType(l.Value)
	case !slices.Contains([]Op{OpGt, OpGte, OpLt, OpLte}, l.Op):
		return nil
	case strings.HasPrefix(l.Field, AttributePrefix):
		if kind == "a boolean" {
			return fmt.Errorf(`%s: op %q takes a number or text, not %v; use eq for true and false`, l.Field, l.Op, l.Value)
		}
	case CoreColumns[l.Field] && kind != "text":
		return fmt.Errorf(`%s: op %q compares text, so it takes a quoted value such as %q, not %s`, l.Field, l.Op, valueText(l.Value), kind)
	}
	return nil
}

// checkTimestampType refuses a value that can't be a time, whatever its
// text. A null is IS NULL in a list.
func checkTimestampType(v any) error {
	if _, ok := v.(string); !ok && v != nil {
		return badTimeValue(v)
	}
	return nil
}

// valueText is a number or boolean as the filters compare it as text.
func valueText(v any) string {
	s, _, _ := scalarValue(v)
	return scalarString(s)
}

// jsonKind names v's JSON type for an error.
func jsonKind(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "text"
	case bool:
		return "a boolean"
	case []any:
		return "a list"
	case map[string]any:
		return "an object"
	}
	return "a number"
}

// checkSortKeys refuses more than maxSortKeys sort keys.
func checkSortKeys(keys []SortKey) error {
	if len(keys) > maxSortKeys {
		return fmt.Errorf("%w: %d sort keys, and at most %d are allowed", ErrInvalidSort, len(keys), maxSortKeys)
	}
	return nil
}
