package query

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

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
}

// Layout lists the promoted columns one segment stores, column name to
// DuckDB type. Active segments and segments sealed before any promotion
// have an empty Layout.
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
	sql, err := c.node(root)
	if err != nil {
		return Compiled{}, err
	}
	return Compiled{SQL: sql, Args: c.args}, nil
}

type compiler struct {
	args     []any
	promoted promote.Snapshot
	layout   Layout
}

func (c *compiler) node(n Node) (string, error) {
	switch x := n.(type) {
	case Group:
		if len(x.Children) == 0 {
			return "", fmt.Errorf("group has no children")
		}
		parts := make([]string, 0, len(x.Children))
		for _, ch := range x.Children {
			s, err := c.node(ch)
			if err != nil {
				return "", err
			}
			if s == "" {
				continue
			}
			parts = append(parts, "("+s+")")
		}
		if len(parts) == 0 {
			return "", nil
		}
		sep := " AND "
		if x.Op == OpOr {
			sep = " OR "
		}
		s := strings.Join(parts, sep)
		if x.Not {
			s = "NOT (" + s + ")"
		}
		return s, nil
	case Leaf:
		return c.leaf(x)
	default:
		return "", fmt.Errorf("unsupported node type %T", n)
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

func (c *compiler) leaf(l Leaf) (string, error) {
	if l.Field == "" {
		return "", fmt.Errorf("leaf missing field")
	}
	isAttr := strings.HasPrefix(l.Field, AttributePrefix)
	if !isAttr && !CoreColumns[l.Field] {
		return "", fmt.Errorf("unknown field %q", l.Field)
	}

	col := columnExpr(l.Field, isAttr)
	exists := col + " IS NOT NULL"
	if isAttr {
		// json_extract keeps an explicit JSON null as a value, so an
		// unpromoted exists matches it.
		exists = columnRawJSON(l.Field) + " IS NOT NULL"
		if f, expr, ok := c.promotedExpr(l.Field); ok {
			if f.Type != promote.TypeString {
				return c.typedLeaf(l, f, expr, col)
			}
			// A string field's typed value is its text form, the
			// expression unpromoted filters use, so every op but exists
			// compiles as before against the column. exists tests the
			// typed value, which is NULL for an explicit JSON null.
			col = expr
			exists = expr + " IS NOT NULL"
		}
	}

	switch l.Op {
	case OpExists:
		return exists, nil
	case OpEq, OpNeq:
		return c.eq(l, col)
	case OpIn, OpNotIn:
		return c.in(l, col)
	case OpContains:
		return c.like(l, col, "%", "%")
	case OpStartsWith:
		return c.like(l, col, "", "%")
	case OpGt, OpLt, OpGte, OpLte:
		return c.rangeOp(l, col, isAttr)
	default:
		return "", fmt.Errorf("invalid op %q", l.Op)
	}
}

// typedLeaf compiles a leaf on a number or bool promoted field. expr is
// the typed value and text the attribute's text form. Values are
// coerced to the field's type (PRD §7.3.4 lenient coercion: "42" and
// 42.0 match 42, "true" matches true); a value that does not coerce
// matches no row. contains and starts_with are text operations, and
// ranges on a bool field have no typed meaning, so those compare the
// text form exactly as an unpromoted field does.
func (c *compiler) typedLeaf(l Leaf, f promote.Field, expr, text string) (string, error) {
	switch l.Op {
	case OpExists:
		return expr + " IS NOT NULL", nil
	case OpContains:
		return c.like(l, text, "%", "%")
	case OpStartsWith:
		return c.like(l, text, "", "%")
	case OpGt, OpLt, OpGte, OpLte:
		if f.Type != promote.TypeNumber {
			return c.rangeOp(l, text, true)
		}
		v, isNil, err := scalarValue(l.Value)
		if err != nil {
			return "", err
		}
		if isNil {
			return "", fmt.Errorf("op %q requires a value", l.Op)
		}
		tv, ok := promote.CoerceValue(v, f.Type)
		if !ok {
			return "FALSE", nil
		}
		c.args = append(c.args, tv)
		return expr + " " + sqlRangeOp(l.Op) + " ?", nil
	case OpEq, OpNeq:
		v, isNil, err := scalarValue(l.Value)
		if err != nil {
			return "", err
		}
		if isNil {
			if l.Op == OpEq {
				return expr + " IS NULL", nil
			}
			return expr + " IS NOT NULL", nil
		}
		tv, ok := promote.CoerceValue(v, f.Type)
		if !ok {
			// Nothing equals a value of the wrong type, and every
			// typed value differs from it.
			if l.Op == OpEq {
				return "FALSE", nil
			}
			return expr + " IS NOT NULL", nil
		}
		c.args = append(c.args, tv)
		if l.Op == OpNeq {
			return expr + " != ?", nil
		}
		return expr + " = ?", nil
	case OpIn, OpNotIn:
		arr, ok := l.Value.([]any)
		if !ok {
			return "", fmt.Errorf("op %q requires an array value", l.Op)
		}
		if len(arr) == 0 {
			return "", fmt.Errorf("op %q requires non-empty array", l.Op)
		}
		hasNull := false
		var values []any
		for _, v := range arr {
			s, isNil, err := scalarValue(v)
			if err != nil {
				return "", err
			}
			if isNil {
				hasNull = true
				continue
			}
			if tv, ok := promote.CoerceValue(s, f.Type); ok {
				values = append(values, tv)
			}
		}
		return c.inSQL(l.Op, expr, expr, values, "?", hasNull), nil
	default:
		return "", fmt.Errorf("invalid op %q", l.Op)
	}
}

// columnExpr returns the SQL expression for the field. For core
// columns it is the bare identifier; for attribute paths it is the
// json_extract_string call.
//
// timestamp is compared as TIMESTAMPTZ so a bound string such as
// "2026-05-12T15:20:00+02:00" keeps its offset, the way Match parses it.
// Segments sealed since #86 already store TIMESTAMPTZ; active segments
// and older sealed segments store a UTC TIMESTAMP, which the cast reads
// as UTC (every connection pins TimeZone to UTC). Without the cast a
// plain TIMESTAMP column drops the offset, so the same filter would
// match differently on old and new segments.
func columnExpr(field string, isAttr bool) string {
	if !isAttr {
		if field == "timestamp" {
			return `CAST("timestamp" AS TIMESTAMPTZ)`
		}
		return quoteIdent(field)
	}
	path := field[len(AttributePrefix):]
	return fmt.Sprintf("json_extract_string(attributes, '$.%s')", escapeSingleQuotes(path))
}

// columnRawJSON returns the raw json_extract expression (returns JSON
// value, not text). Used for `exists` checks on unpromoted attributes.
func columnRawJSON(field string) string {
	path := field[len(AttributePrefix):]
	return fmt.Sprintf("json_extract(attributes, '$.%s')", escapeSingleQuotes(path))
}

func (c *compiler) eq(l Leaf, col string) (string, error) {
	val, isNil, err := scalarValue(l.Value)
	if err != nil {
		return "", err
	}
	if isNil {
		if l.Op == OpEq {
			return col + " IS NULL", nil
		}
		return col + " IS NOT NULL", nil
	}
	// Columns compare as text (attributes via json_extract_string), so a
	// number or bool binds as its text form, the way Match compares it.
	// That gives the lenient coercion of PRD §7.3.4 ("500" matches 500)
	// and keeps LOWER() and the VARCHAR column from meeting a BIGINT.
	val = scalarString(val)
	left, right := col, "?"
	if shouldLower(l) {
		left = "LOWER(" + col + ")"
		right = "LOWER(?)"
		val = lowerString(val)
	}
	op := "="
	if l.Op == OpNeq {
		op = "!="
	}
	c.args = append(c.args, val)
	return left + " " + op + " " + right, nil
}

func (c *compiler) in(l Leaf, col string) (string, error) {
	arr, ok := l.Value.([]any)
	if !ok {
		return "", fmt.Errorf("op %q requires an array value", l.Op)
	}
	if len(arr) == 0 {
		return "", fmt.Errorf("op %q requires non-empty array", l.Op)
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
	for _, v := range arr {
		s, isNil, err := scalarValue(v)
		if err != nil {
			return "", err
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
	}
	return c.inSQL(l.Op, col, left, values, placeholder, hasNull), nil
}

// inSQL builds an IN / NOT IN predicate. col is the value tested for
// NULL, left the (possibly lowered) value compared with the list.
// With no usable values and no null in the list, IN matches nothing
// and NOT IN matches every row with a value.
func (c *compiler) inSQL(op Op, col, left string, values []any, placeholder string, hasNull bool) string {
	var sql string
	if len(values) > 0 {
		placeholders := make([]string, len(values))
		for i := range placeholders {
			placeholders[i] = placeholder
		}
		if op == OpNotIn {
			sql = left + " NOT IN (" + strings.Join(placeholders, ", ") + ")"
		} else {
			sql = left + " IN (" + strings.Join(placeholders, ", ") + ")"
		}
		c.args = append(c.args, values...)
	}
	if hasNull {
		nullPred := col + " IS NULL"
		if op == OpNotIn {
			nullPred = col + " IS NOT NULL"
		}
		if sql == "" {
			sql = nullPred
		} else if op == OpNotIn {
			sql = "(" + sql + " AND " + nullPred + ")"
		} else {
			sql = "(" + sql + " OR " + nullPred + ")"
		}
	}
	if sql == "" {
		if op == OpNotIn {
			return col + " IS NOT NULL"
		}
		return "FALSE"
	}
	return sql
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
	patternExpr := "?"
	if shouldLower(l) {
		left = "LOWER(" + col + ")"
		patternExpr = "LOWER(?)"
		pattern = strings.ToLower(pattern)
	}
	c.args = append(c.args, pattern)
	return left + " LIKE " + patternExpr + ` ESCAPE '\'`, nil
}

func (c *compiler) rangeOp(l Leaf, col string, isAttr bool) (string, error) {
	val, isNil, err := scalarValue(l.Value)
	if err != nil {
		return "", err
	}
	if isNil {
		return "", fmt.Errorf("op %q requires a value", l.Op)
	}
	op := sqlRangeOp(l.Op)
	// Numeric range on attributes: cast both sides to DOUBLE so a
	// stored "1500" string compares as 1500 rather than lexicographically.
	// TRY_CAST, so a stored value that is not a number fails to match
	// instead of failing the query (PRD §7.3.4).
	if isAttr {
		if n, ok := toFloat(val); ok {
			c.args = append(c.args, n)
			return "TRY_CAST(" + col + " AS DOUBLE) " + op + " ?", nil
		}
	}
	c.args = append(c.args, val)
	return col + " " + op + " ?", nil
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

// CompileSearch builds a free-text search predicate against `message`
// and `raw`. Empty input returns an empty Compiled.
func CompileSearch(text string) Compiled {
	text = strings.TrimSpace(text)
	if text == "" {
		return Compiled{}
	}
	pattern := "%" + strings.ToLower(escapeLike(text)) + "%"
	return Compiled{
		SQL:  `(LOWER(message) LIKE ? ESCAPE '\' OR LOWER(raw) LIKE ? ESCAPE '\')`,
		Args: []any{pattern, pattern},
	}
}

// CombineAnd joins two compiled WHERE fragments with AND. Empty
// fragments are skipped so callers can pass optional filters.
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
	for _, p := range keep {
		sqls = append(sqls, "("+p.SQL+")")
		args = append(args, p.Args...)
	}
	return Compiled{SQL: strings.Join(sqls, " AND "), Args: args}
}
