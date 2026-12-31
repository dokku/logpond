package query

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/promote"
)

// CoreColumns lists the fields directly stored as columns (PRD §7.2).
var CoreColumns = map[string]bool{
	"timestamp": true,
	"service":   true,
	"level":     true,
	"message":   true,
	"host":      true,
	"source":    true,
	"raw":       true,
}

// AttributePrefix marks a field path that addresses the JSON attributes
// column rather than a core column.
const AttributePrefix = "attributes."

// Compiled is a SQL fragment plus its bound arguments.
type Compiled struct {
	SQL  string
	Args []any
	// rule is what this exact SQL can be decided on from a sealed file's
	// statistics (#305); nil is unknown.
	rule *rule
	// noSkip: the SQL holds a predicate DuckDB may fail on, so no file
	// is skipped by any clause it is part of (timestampDecidable).
	noSkip bool
	// mask is the conditions on raw of a version 2 segment that SQL
	// reads as columns, which the statement's source has to compute
	// (maskSource): a statement that reads its rows from anything else
	// fails, since no stored column has such a name.
	mask []maskCond
	// maskRefs is how often SQL reads one of mask's columns: two leaves
	// that hold the same condition read one column twice.
	maskRefs int
}

// Layout lists the promoted columns one segment stores, column name to
// DuckDB type. Open segments (openLayout) and segments sealed before any
// promotion have no promoted columns. It also names the segment's row schema
// version when that is not 1 (SchemaVersion, #143), since free text
// and a filter on raw read a different column on a version 2 segment.
type Layout map[string]string

// Compile turns a filter tree into a DuckDB WHERE-clause fragment.
// Returns an empty SQL string for a tree with no leaves (which the
// caller treats as TRUE). Every attribute field compiles as
// unpromoted; CompileWith knows about promoted fields.
func Compile(root Node) (Compiled, error) {
	return CompileWith(root, promote.Snapshot{}, nil)
}

// CompileWith compiles root for one segment. A leaf on a field in
// promoted reads the segment's column when layout has it with the
// field's type, and otherwise the same typed value computed from the
// attributes JSON (promote.ValueSQL), so both kinds of segment match
// the same rows.
func CompileWith(root Node, promoted promote.Snapshot, layout Layout) (Compiled, error) {
	c := &compiler{promoted: promoted, layout: layout}
	sql, r, err := c.node(root)
	if err != nil {
		return Compiled{}, err
	}
	if sql == "" {
		r = nil
	}
	return Compiled{SQL: sql, Args: c.args, rule: r, noSkip: c.noSkip, mask: c.mask, maskRefs: c.maskRefs}, nil
}

type compiler struct {
	// mask is the raw conditions the function answers (line_mask.go).
	mask     []maskCond
	maskRefs int
	args     []any
	promoted promote.Snapshot
	layout   Layout
	noSkip   bool
}

// Every method that writes a predicate returns its rule beside it
// (#305): nil (unknown) unless the predicate can be decided from a
// file's statistics.

func (c *compiler) node(n Node) (string, *rule, error) {
	switch x := n.(type) {
	case Group:
		if len(x.Children) == 0 {
			return "", nil, fmt.Errorf("group has no children")
		}
		parts := make([]string, 0, len(x.Children))
		rules := make([]*rule, 0, len(x.Children))
		for _, ch := range x.Children {
			s, r, err := c.node(ch)
			if err != nil {
				return "", nil, err
			}
			if s == "" {
				continue
			}
			parts = append(parts, "("+s+")")
			rules = append(rules, r)
		}
		if len(parts) == 0 {
			return "", nil, nil
		}
		sep := " AND "
		r := ruleAndOf(rules...)
		if x.Op == OpOr {
			sep = " OR "
			r = ruleOrOf(rules...)
		}
		s := strings.Join(parts, sep)
		if x.Not {
			// The complement can't be ruled out from min and max.
			s, r = negate(s), nil
		}
		return s, r, nil
	case Leaf:
		return c.leaf(x)
	default:
		return "", nil, fmt.Errorf("unsupported node type %T", n)
	}
}

// promotedExpr returns the promoted field named field and the SQL for
// its typed value on this segment: the column, or promote.ValueSQL
// when the segment has no column of the field's type.
func (c *compiler) promotedExpr(field string) (promote.Field, string, bool) {
	return PromotedExpr(field, c.promoted, c.layout)
}

// PromotedExpr is promotedExpr for callers outside the compiler (facet
// aggregation).
func PromotedExpr(field string, promoted promote.Snapshot, layout Layout) (promote.Field, string, bool) {
	f, ok := promoted.Lookup(field)
	if !ok {
		return promote.Field{}, "", false
	}
	if layout[f.Name] == f.Type.SQLType() {
		return f, quoteIdent(f.Name), true
	}
	return f, promote.ValueSQL(f), true
}

// negate returns the complement of predicate s. A predicate on a field
// a row lacks is NULL in SQL, and NOT NULL is NULL, which drops the
// row; Logpond negates as the complement instead (PRD §7.3.4), so a
// row without the field matches a negated filter, as Match has it.
// COALESCE turns NULL into FALSE before NOT.
func negate(s string) string {
	return "NOT COALESCE(" + s + ", FALSE)"
}

// positiveOp maps neq and not_in to the op they negate.
func positiveOp(o Op) (Op, bool) {
	switch o {
	case OpNeq:
		return OpEq, true
	case OpNotIn:
		return OpIn, true
	}
	return o, false
}

func (c *compiler) leaf(l Leaf) (string, *rule, error) {
	if l.Op == OpSearch {
		// A free-text search leaf (#321), the top-level search's SQL. One
		// with no terms is TRUE, not "", so an OR around it stays true.
		s, _ := l.Value.(string)
		sc := CompileSearchFor(s, c.layout)
		if sc.SQL == "" {
			return "TRUE", nil, nil
		}
		c.args = append(c.args, sc.Args...)
		return sc.SQL, nil, nil
	}
	// neq and not_in are the complement of eq and in, the same as a
	// negated group around them (PRD §7.3.2 folds one into the other).
	if pos, ok := positiveOp(l.Op); ok {
		l.Op = pos
		s, _, err := c.leaf(l)
		if err != nil {
			return "", nil, err
		}
		return negate(s), nil, nil
	}
	if l.Field == "" {
		return "", nil, fmt.Errorf("leaf missing field")
	}
	isAttr := strings.HasPrefix(l.Field, AttributePrefix)
	if !isAttr && !CoreColumns[l.Field] {
		return "", nil, fmt.Errorf("unknown field %q", l.Field)
	}
	if !isAttr && l.Field == colTimestamp {
		if !timestampDecidable(l) {
			c.noSkip = true
		}
	}

	// An attribute's text form (json_extract_string) is NULL for a
	// missing key and for an explicit JSON null, so exists is false for
	// both (PRD §7.3.4).
	col, err := columnExpr(l.Field, isAttr)
	if err != nil {
		return "", nil, err
	}
	if !isAttr && l.Field == colRaw && c.layout.SchemaVersion() >= SchemaV2 {
		// A version 2 segment has no raw column: the leaf compares the
		// line as it was sent, rebuilt where a row is split (#143).
		return c.lineLeaf(l)
	}
	// stored is the column col reads as is, which a rule can decide on;
	// "" for an expression over attributes.
	stored := ""
	if !isAttr {
		stored = l.Field
	}
	if isAttr {
		if f, expr, ok := c.promotedExpr(l.Field); ok {
			if f.Type != promote.TypeString {
				typedStored := ""
				if expr == quoteIdent(f.Name) {
					typedStored = f.Name
				}
				return c.typedLeaf(l, f, expr, col, typedStored)
			}
			// A string field's typed value is its text form, the
			// expression unpromoted filters use, so it compiles the
			// same against the column.
			col = expr
			if expr == quoteIdent(f.Name) {
				stored = f.Name
			}
		}
	}

	switch l.Op {
	case OpExists:
		return col + " IS NOT NULL", nullRule(stored, false), nil
	case OpEq:
		return c.eq(l, col, stored)
	case OpIn:
		return c.in(l, col, stored)
	case OpContains:
		s, err := c.contains(l, col)
		return s, nil, err
	case OpStartsWith:
		s, err := c.like(l, col, "", "%")
		return s, nil, err
	case OpGt, OpLt, OpGte, OpLte:
		return c.rangeOp(l, col, isAttr, stored)
	default:
		return "", nil, fmt.Errorf("invalid op %q", l.Op)
	}
}

// lineLeaf compiles a filter on raw for a version 2 segment, so that it
// matches the line as it was sent, as on a version 1 segment. The line
// is not in SQL: each comparison is a condition the statement's source
// answers (line_mask.go), with the functions the live tail matches
// with. rest is NULL exactly when the line is, so the NULL tests and
// their rule read it. No file is skipped by the line's values: a
// version 2 file has no statistics of the whole line.
func (c *compiler) lineLeaf(l Leaf) (string, *rule, error) {
	fold := shouldLower(l)
	text := func() (string, error) {
		val, isNil, err := scalarValue(l.Value)
		if err != nil {
			return "", err
		}
		if isNil {
			return "", fmt.Errorf("op %q does not accept null", l.Op)
		}
		return fmt.Sprintf("%v", val), nil
	}
	switch l.Op {
	case OpExists:
		return colRest + " IS NOT NULL", nullRule(colRaw, false), nil
	case OpEq:
		val, isNil, err := scalarValue(l.Value)
		if err != nil {
			return "", nil, err
		}
		if isNil {
			return colRest + " IS NULL", nullRule(colRaw, true), nil
		}
		return c.maskRef(newMaskCond(OpEq, fold, []string{scalarString(val)})), nil, nil
	case OpIn:
		arr, ok := l.Value.([]any)
		if !ok {
			return "", nil, fmt.Errorf("op %q requires an array value", l.Op)
		}
		if len(arr) == 0 {
			return "", nil, fmt.Errorf("op %q requires non-empty array", l.Op)
		}
		var values []string
		hasNull := false
		for _, v := range arr {
			val, isNil, err := scalarValue(v)
			if err != nil {
				return "", nil, err
			}
			if isNil {
				hasNull = true
				continue
			}
			values = append(values, scalarString(val))
		}
		switch {
		case len(values) == 0 && hasNull:
			return colRest + " IS NULL", nullRule(colRaw, true), nil
		case len(values) == 0:
			return "FALSE", falseRule, nil
		}
		s := c.maskRef(newMaskCond(OpIn, fold, values))
		if hasNull {
			s = "(" + s + " OR " + colRest + " IS NULL)"
		}
		return s, nil, nil
	case OpContains, OpStartsWith:
		v, err := text()
		if err != nil {
			return "", nil, err
		}
		return c.maskRef(newMaskCond(l.Op, fold, []string{v})), nil, nil
	case OpGt, OpLt, OpGte, OpLte:
		val, isNil, err := scalarValue(l.Value)
		if err != nil {
			return "", nil, err
		}
		if isNil {
			return "", nil, fmt.Errorf("op %q requires a value", l.Op)
		}
		v, isString := val.(string)
		if !isString {
			// A number or bool against text fails in DuckDB unless
			// every line is a number, as on a version 1 segment. A
			// split row's line is a JSON object and its rest is not a
			// number either, so rest fails or compares as raw does.
			s, _, err := c.rangeOp(l, colRest, false, "")
			return s, nil, err
		}
		// Text compares byte by byte. When every split row of the file
		// has more bytes of rest before its message than the value has
		// (footer.splitFrom), the line and rest differ from the value
		// at the same byte, or both start with it and are longer: the
		// filter is the same range on rest, which DuckDB decides for a
		// row group from the column's statistics, as it does for raw
		// in a version 1 file. The offset must be past the value's
		// end, not at it: only then is rest longer than the value
		// whatever the row holds.
		if from, ok := c.layout.splitFrom(); ok && lineRangeOnRest && from > int64(len(v)) {
			s, _, err := c.rangeOp(l, colRest, false, "")
			return s, nil, err
		}
		return c.maskRef(newMaskCond(l.Op, false, []string{v})), nil, nil
	default:
		return "", nil, fmt.Errorf("invalid op %q", l.Op)
	}
}

// lineRangeOnRest turns on the range on raw that a file's footer lets
// compare rest alone; tests turn it off to compare with the row by row
// form.
var lineRangeOnRest = true

// timestampDecidable reports whether DuckDB is sure to run timestamp
// leaf l on any file: its values are RFC 3339 times Go parses, and it
// isn't a text comparison (case-insensitive eq or in, contains,
// starts_with), which doesn't bind on a time. A comma before the
// fraction of a second is RFC 3339 to Go but not to DuckDB. Otherwise
// DuckDB may fail
// on a file, or accept a value Go can't decide (a time without a zone,
// "2026-05-12 13:25:00"), so a statement holding l reads every file as
// before #305: whether it fails can't depend on a skipped file.
func timestampDecidable(l Leaf) bool {
	switch l.Op {
	case OpExists:
		return true
	case OpContains, OpStartsWith:
		return false
	}
	values := []any{l.Value}
	if l.Op == OpIn {
		arr, ok := l.Value.([]any)
		if !ok {
			return true // in reports it
		}
		values = arr
	}
	for _, v := range values {
		s, isNil, err := scalarValue(v)
		if err != nil || isNil {
			continue // the op reports it, or compiles IS NULL
		}
		if (l.Op == OpEq || l.Op == OpIn) && !l.CaseSensitive {
			return false
		}
		str, ok := s.(string)
		if !ok {
			return false
		}
		if _, ok := ruleTimeValue(str); !ok {
			return false
		}
	}
	return true
}

// nullRule is the node for stored IS NULL (isNull) or IS NOT NULL.
func nullRule(stored string, isNull bool) *rule {
	if stored == "" {
		return nil
	}
	return &rule{kind: ruleNull, col: stored, isNull: isNull}
}

// eqRule is the node for col = v (or LOWER(col) = LOWER(v) when lower)
// with v the bound argument: a string range on a text column, a time
// node on timestamp. A non-ASCII value compared lowered is unknown.
func eqRule(stored string, v any, lower bool) *rule {
	s, ok := v.(string)
	if stored == "" || !ok {
		return nil
	}
	if stored == colTimestamp {
		if lower {
			return nil
		}
		return timeStringRule(OpEq, s)
	}
	if !lower {
		return &rule{kind: ruleStrEq, col: stored, s: s}
	}
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 || ('A' <= s[i] && s[i] <= 'Z') {
			return nil
		}
	}
	return &rule{kind: ruleStrEqCI, col: stored, s: s}
}

// typedLeaf compiles a leaf on a number or bool promoted field. expr is
// the typed value and text the attribute's text form. Values are
// coerced to the field's type (PRD §7.3.4 lenient coercion: "42" and
// 42.0 match 42, "true" matches true); a value that does not coerce
// matches no row. contains and starts_with are text operations, and
// ranges on a bool field have no typed meaning, so those compare the
// text form exactly as an unpromoted field does.
//
// stored is the promoted column when expr reads it, "" when expr is
// promote.ValueSQL over the attributes JSON.
func (c *compiler) typedLeaf(l Leaf, f promote.Field, expr, text, stored string) (string, *rule, error) {
	// typedRule is the node for expr op tv.
	typedRule := func(op Op, tv any) *rule {
		if stored == "" {
			return nil
		}
		switch x := tv.(type) {
		case float64:
			if op == OpEq {
				return &rule{kind: ruleDoubleEq, col: stored, f: x}
			}
			return &rule{kind: ruleDoubleRange, col: stored, op: op, f: x}
		case bool:
			if op == OpEq {
				return &rule{kind: ruleBoolEq, col: stored, b: x}
			}
		}
		return nil
	}
	switch l.Op {
	case OpExists:
		return expr + " IS NOT NULL", nullRule(stored, false), nil
	case OpContains:
		s, err := c.contains(l, text)
		return s, nil, err
	case OpStartsWith:
		s, err := c.like(l, text, "", "%")
		return s, nil, err
	case OpGt, OpLt, OpGte, OpLte:
		if f.Type != promote.TypeNumber {
			// The text form over the attributes JSON.
			return c.rangeOp(l, text, true, "")
		}
		v, isNil, err := scalarValue(l.Value)
		if err != nil {
			return "", nil, err
		}
		if isNil {
			return "", nil, fmt.Errorf("op %q requires a value", l.Op)
		}
		tv, ok := promote.CoerceValue(v, f.Type)
		if !ok {
			return "FALSE", falseRule, nil
		}
		c.args = append(c.args, tv)
		return expr + " " + sqlRangeOp(l.Op) + " ?", typedRule(l.Op, tv), nil
	case OpEq:
		v, isNil, err := scalarValue(l.Value)
		if err != nil {
			return "", nil, err
		}
		if isNil {
			return expr + " IS NULL", nullRule(stored, true), nil
		}
		tv, ok := promote.CoerceValue(v, f.Type)
		if !ok {
			// Nothing equals a value of the wrong type.
			return "FALSE", falseRule, nil
		}
		c.args = append(c.args, tv)
		return expr + " = ?", typedRule(OpEq, tv), nil
	case OpIn:
		arr, ok := l.Value.([]any)
		if !ok {
			return "", nil, fmt.Errorf("op %q requires an array value", l.Op)
		}
		if len(arr) == 0 {
			return "", nil, fmt.Errorf("op %q requires non-empty array", l.Op)
		}
		hasNull := false
		var values []any
		var rules []*rule
		for _, v := range arr {
			s, isNil, err := scalarValue(v)
			if err != nil {
				return "", nil, err
			}
			if isNil {
				hasNull = true
				continue
			}
			if tv, ok := promote.CoerceValue(s, f.Type); ok {
				values = append(values, tv)
				rules = append(rules, typedRule(OpEq, tv))
			}
		}
		s, r := c.inSQL(expr, expr, values, "?", hasNull, rules, stored)
		return s, r, nil
	default:
		return "", nil, fmt.Errorf("invalid op %q", l.Op)
	}
}

// columnExpr returns the SQL expression for the field. For core
// columns it is the bare identifier; for attribute paths it is the
// json_extract_string call (attrTextSQL), an error for a path the
// query engine can't read.
//
// timestamp is compared as TIMESTAMPTZ so a bound string such as
// "2026-05-12T15:20:00+02:00" keeps its offset, the way Match parses it.
// Segments sealed since #86 already store TIMESTAMPTZ; active segments
// and older sealed segments store a UTC TIMESTAMP, which the cast reads
// as UTC (every connection pins TimeZone to UTC). Without the cast a
// plain TIMESTAMP column drops the offset, so the same filter would
// match differently on old and new segments.
func columnExpr(field string, isAttr bool) (string, error) {
	if !isAttr {
		if field == "timestamp" {
			return `CAST("timestamp" AS TIMESTAMPTZ)`, nil
		}
		return quoteIdent(field), nil
	}
	return attrTextSQL(field[len(AttributePrefix):])
}

func (c *compiler) eq(l Leaf, col, stored string) (string, *rule, error) {
	val, isNil, err := scalarValue(l.Value)
	if err != nil {
		return "", nil, err
	}
	if isNil {
		return col + " IS NULL", nullRule(stored, true), nil
	}
	// Columns compare as text (attributes via json_extract_string), so a
	// number or bool binds as its text form, the way Match compares it.
	// That gives the lenient coercion of PRD §7.3.4 ("500" matches 500)
	// and keeps LOWER() and the VARCHAR column from meeting a BIGINT.
	val = scalarString(val)
	left := col
	lower := shouldLower(l)
	if lower {
		left = "LOWER(" + col + ")"
		val = lowerString(val)
	}
	right, arg := textParam(val)
	if lower {
		right = "LOWER(" + right + ")"
	}
	c.args = append(c.args, arg)
	return left + " = " + right, eqRule(stored, val, lower), nil
}

func (c *compiler) in(l Leaf, col, stored string) (string, *rule, error) {
	arr, ok := l.Value.([]any)
	if !ok {
		return "", nil, fmt.Errorf("op %q requires an array value", l.Op)
	}
	if len(arr) == 0 {
		return "", nil, fmt.Errorf("op %q requires non-empty array", l.Op)
	}
	left := col
	placeholder := "?"
	useLower := shouldLower(l)
	if useLower {
		left = "LOWER(" + col + ")"
		placeholder = "LOWER(?)"
	}
	hasNull := false
	values := make([]any, 0, len(arr))
	rules := make([]*rule, 0, len(arr))
	for _, v := range arr {
		s, isNil, err := scalarValue(v)
		if err != nil {
			return "", nil, err
		}
		if isNil {
			hasNull = true
			continue
		}
		s = scalarString(s) // text comparison, as in eq
		if useLower {
			s = lowerString(s)
		}
		values = append(values, s)
		rules = append(rules, eqRule(stored, s, useLower))
	}
	sql, r := c.inSQL(col, left, values, placeholder, hasNull, rules, stored)
	return sql, r, nil
}

// inSQL builds an IN predicate. col is the value tested for NULL,
// left the (possibly lowered) value compared with the list. A null in
// the list also matches rows without a value; with no usable values
// and no null, IN matches nothing. Its rule is the OR of each value's
// (rules) and the null test's.
func (c *compiler) inSQL(col, left string, values []any, placeholder string, hasNull bool, rules []*rule, stored string) (string, *rule) {
	var parts []string
	var alts []*rule
	if len(values) > 0 {
		placeholders := make([]string, len(values))
		for i, v := range values {
			param, arg := textParam(v)
			placeholders[i] = strings.Replace(placeholder, "?", param, 1)
			c.args = append(c.args, arg)
		}
		parts = append(parts, left+" IN ("+strings.Join(placeholders, ", ")+")")
		alts = append(alts, ruleOrOf(rules...))
	}
	if hasNull {
		parts = append(parts, col+" IS NULL")
		alts = append(alts, nullRule(stored, true))
	}
	switch len(parts) {
	case 0:
		return "FALSE", falseRule
	case 1:
		return parts[0], alts[0]
	}
	return "(" + parts[0] + " OR " + parts[1] + ")", ruleOrOf(alts...)
}

func (c *compiler) like(l Leaf, col, leftWild, rightWild string) (string, error) {
	val, isNil, err := scalarValue(l.Value)
	if err != nil {
		return "", err
	}
	if isNil {
		return "", fmt.Errorf("op %q does not accept null", l.Op)
	}
	pattern := leftWild + escapeLike(val) + rightWild
	left := col
	lower := shouldLower(l)
	if lower {
		left = "LOWER(" + col + ")"
		pattern = strings.ToLower(pattern)
	}
	patternExpr, arg := textParam(pattern)
	if lower {
		patternExpr = "LOWER(" + patternExpr + ")"
	}
	c.args = append(c.args, arg)
	return left + " LIKE " + patternExpr + ` ESCAPE '\'`, nil
}

// contains matches val anywhere in col. It gives the same rows as
// LIKE '%val%' with val escaped, and runs 2-3 times faster on wide
// columns (#217).
func (c *compiler) contains(l Leaf, col string) (string, error) {
	val, isNil, err := scalarValue(l.Value)
	if err != nil {
		return "", err
	}
	if isNil {
		return "", fmt.Errorf("op %q does not accept null", l.Op)
	}
	needle := fmt.Sprintf("%v", val)
	if shouldLower(l) {
		param, arg := textParam(strings.ToLower(needle))
		c.args = append(c.args, arg)
		return "contains(LOWER(" + col + "), LOWER(" + param + "))", nil
	}
	param, arg := textParam(needle)
	c.args = append(c.args, arg)
	return "contains(" + col + ", " + param + ")", nil
}

func (c *compiler) rangeOp(l Leaf, col string, isAttr bool, stored string) (string, *rule, error) {
	val, isNil, err := scalarValue(l.Value)
	if err != nil {
		return "", nil, err
	}
	if isNil {
		return "", nil, fmt.Errorf("op %q requires a value", l.Op)
	}
	op := sqlRangeOp(l.Op)
	// Numeric range on attributes: cast both sides to DOUBLE so a
	// stored "1500" string compares as 1500 rather than lexicographically.
	// TRY_CAST, so a stored value that is not a number fails to match
	// instead of failing the query (PRD §7.3.4). Unknown to the rule.
	if isAttr {
		if n, ok := toFloat(val); ok {
			c.args = append(c.args, n)
			return "TRY_CAST(" + col + " AS DOUBLE) " + op + " ?", nil, nil
		}
	}
	param, arg := textParam(val)
	c.args = append(c.args, arg)
	// Only a string argument compares the column as it is stored. A
	// number or bool against text (a core column, or an attribute with a
	// bool) may not bind in DuckDB, so, as for timestamp leaves, no file
	// is skipped: the request fails as it did, whatever the files.
	var r *rule
	s, isString := val.(string)
	if !isString {
		c.noSkip = true
	}
	if isString && stored != "" {
		if stored == colTimestamp {
			r = timeStringRule(l.Op, s)
		} else {
			r = &rule{kind: ruleStrRange, col: stored, op: l.Op, s: s}
		}
	}
	return col + " " + op + " " + param, r, nil
}

func sqlRangeOp(o Op) string {
	switch o {
	case OpGt:
		return ">"
	case OpLt:
		return "<"
	case OpGte:
		return ">="
	case OpLte:
		return "<="
	}
	return "="
}

// shouldLower decides whether a comparison wraps both sides in
// LOWER(). String-typed ops with case_sensitive=false qualify
// (§7.3.4).
func shouldLower(l Leaf) bool {
	if l.CaseSensitive {
		return false
	}
	switch l.Op {
	case OpEq, OpNeq, OpContains, OpStartsWith, OpIn, OpNotIn:
		return true
	}
	return false
}

// scalarValue normalises an interface{} value pulled from JSON into a
// driver-friendly representation. Numbers become float64/int64; bools
// become bool; nil signals SQL NULL. Returns (value, isNull, err).
func scalarValue(v any) (any, bool, error) {
	switch x := v.(type) {
	case nil:
		return nil, true, nil
	case string:
		return x, false, nil
	case bool:
		return x, false, nil
	case float64:
		if x == float64(int64(x)) {
			return int64(x), false, nil
		}
		return x, false, nil
	case int:
		return int64(x), false, nil
	case int64:
		return x, false, nil
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i, false, nil
		}
		if f, err := x.Float64(); err == nil {
			return f, false, nil
		}
		return x.String(), false, nil
	default:
		return nil, false, fmt.Errorf("unsupported value type %T", v)
	}
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		if err != nil {
			return 0, false
		}
		return f, true
	}
	return 0, false
}

func lowerString(v any) any {
	if s, ok := v.(string); ok {
		return strings.ToLower(s)
	}
	return v
}

// escapeLike escapes the LIKE wildcards (`%`, `_`) and the escape
// character (`\`) so user input is matched literally inside a LIKE
// pattern.
func escapeLike(v any) string {
	s := fmt.Sprintf("%v", v)
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

func escapeSingleQuotes(s string) string { return strings.ReplaceAll(s, "'", "''") }

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// CompileSearch is CompileSearchFor on a version 1 segment.
func CompileSearch(text string) Compiled { return CompileSearchFor(text, nil) }

// CompileSearchFor builds the free-text search predicate (#321) for a
// segment with the given layout: each term of text (SearchTerms) must
// be in `message` or in the segment's line column (`raw`, or `rest` on
// a version 2 segment, #143), so the terms are AND-ed and each one
// reads both columns. A text with no terms returns an empty Compiled.
//
// A term is an RE2 regexp over the stored text with no LOWER: each
// character of the term is the class of the characters whose lower case
// (unicode.ToLower, Go's own tables) is the term character's, so a
// substring matches exactly when its lower case, rune by rune, is the
// term's, as the live tail's matchers test. It reads the column once
// and is faster than lowering it (#321's measurements). A plain term
// past MaxSearchPositions or MaxSearchPattern, where RE2 can slow down
// by hundreds of times, uses contains(LOWER(col), ?) instead, whose
// agreement with Go's case mapping the all-code-point test pins.
func CompileSearchFor(text string, layout Layout) Compiled {
	terms := SearchTerms(text)
	if len(terms) == 0 {
		return Compiled{}
	}
	line := layout.lineColumn()
	sqls := make([]string, len(terms))
	args := make([]any, 0, 2*len(terms))
	for i, t := range terms {
		s, arg := searchTermSQL(t)
		if line != colRaw {
			s = strings.ReplaceAll(s, "(raw", "("+line)
		}
		if layout.SchemaVersion() >= SchemaV2 && (!layout.ownLengths() || termStraddles(t)) {
			s = searchSplitSQL(s, !layout.ownLengths())
		}
		sqls[i] = s
		for range strings.Count(s, "?") {
			args = append(args, arg)
		}
	}
	return Compiled{SQL: strings.Join(sqls, " AND "), Args: args}
}

// searchSplitSQL is a version 2 term predicate s, "(f(message) OR
// f(rest))", that looks for the term in the two parts of a split row's
// rest apart (#394): the message was taken out between them, so a term
// found across the two is in no part of the line. The parts are only
// cut for a row whose rest holds the term. foreign is set for a file
// Logpond did not write, whose offset may sit inside a character: such
// a row's parts are no text, and it is matched on its rest as a whole.
func searchSplitSQL(s string, foreign bool) string {
	message, rest, ok := strings.Cut(strings.TrimSuffix(strings.TrimPrefix(s, "("), ")"), " OR ")
	if !ok {
		return s
	}
	text := func(part string) string {
		if foreign {
			return "try(decode(" + part + "))"
		}
		return "decode(" + part + ")"
	}
	at := atSQL
	before := strings.Replace(rest, "(rest", "("+text("encode(rest)[1:"+at+"]"), 1)
	after := strings.Replace(rest, "(rest", "("+text("encode(rest)["+at+" + 1:]"), 1)
	return "(" + message + " OR (" + rest + " AND (" + at + " IS NULL OR " + at + " < 0 OR coalesce(" + before + " OR " + after + ", true))))"
}

// termStraddles reports whether a match of t can lie across the place
// a split row's message was taken from in a line Logpond split itself
// (ingest's splitLine): the message was a JSON value, so the byte
// before it is a colon, a bracket, a comma or white space, and the
// byte after it a comma, a closing bracket or brace, or white space. A
// term with no such pair of bytes next to each other is in one part of
// rest whenever it is in rest. A wildcard can stand for either byte.
func termStraddles(t SearchTerm) bool {
	if t.Wildcard && CheckWildcard(t.Text) == nil {
		return true
	}
	text := t.Text
	if t.Wildcard {
		text = unescapeWord(t.Text)
	}
	return textStraddles(text)
}

func textStraddles(text string) bool {
	for i := 1; i < len(text); i++ {
		if strings.IndexByte(":[, \t\n\r", text[i-1]) >= 0 && strings.IndexByte(",}] \t\n\r", text[i]) >= 0 {
			return true
		}
	}
	return false
}

// The term predicates on a version 1 segment. On another the line
// column's name stands in for raw.
const (
	searchRegexpSQL   = `(regexp_matches(message, ?) OR regexp_matches(raw, ?))`
	searchContainsSQL = `(contains(LOWER(message), ?) OR contains(LOWER(raw), ?))`
)

// searchTermSQL returns one term's predicate on a version 1 segment
// and the argument it takes twice.
func searchTermSQL(t SearchTerm) (string, string) {
	if t.Wildcard {
		if CheckWildcard(t.Text) == nil {
			return searchRegexpSQL, wildPattern(parseWildcard(t.Text))
		}
		// Refused by ValidateSearch; a stored one is its literal text.
		t = SearchTerm{Text: unescapeWord(t.Text)}
	}
	if utf8.RuneCountInString(t.Text) <= MaxSearchPositions {
		if p := plainPattern(t.Text); len(p) <= MaxSearchPattern {
			return searchRegexpSQL, p
		}
	}
	param, arg := textArg(strings.ToLower(t.Text))
	return strings.ReplaceAll(searchContainsSQL, "?", param), arg
}

// CombineAnd joins compiled WHERE fragments with AND. Empty fragments
// are skipped so callers can pass optional filters. It is the only way
// two clauses become one: it keeps the conditions on raw of each
// (Compiled.mask).
func CombineAnd(parts ...Compiled) Compiled {
	keep := parts[:0]
	for _, p := range parts {
		if p.SQL != "" {
			keep = append(keep, p)
		}
	}
	if len(keep) == 0 {
		return Compiled{}
	}
	if len(keep) == 1 {
		return keep[0]
	}
	sqls := make([]string, 0, len(keep))
	args := []any{}
	rules := make([]*rule, 0, len(keep))
	noSkip := false
	var mask []maskCond
	refs := 0
	for _, p := range keep {
		mask = joinMasks(mask, p.mask)
		refs += p.maskRefs
		sqls = append(sqls, "("+p.SQL+")")
		args = append(args, p.Args...)
		rules = append(rules, p.rule)
		noSkip = noSkip || p.noSkip
	}
	return Compiled{SQL: strings.Join(sqls, " AND "), Args: args, rule: ruleAndOf(rules...), noSkip: noSkip, mask: mask, maskRefs: refs}
}
