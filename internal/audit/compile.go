package audit

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
)

// MaxQueryBytes caps an audit query string.
const MaxQueryBytes = 2 << 10

// QueryError is a bad audit query. Col is the 1-based column when known.
type QueryError struct {
	Col int
	Msg string
}

func (e QueryError) Error() string { return e.Msg }

// ErrFilterTooDeep is returned when the query nests too deeply.
var ErrFilterTooDeep = query.ErrFilterTooDeep

type fieldKind int

const (
	textField fieldKind = iota
	numField
)

type auditField struct {
	col  string
	kind fieldKind
}

// fields maps query fields to audit_events columns (section 14a).
var fields = map[string]auditField{
	"who":         {"actor_name", textField},
	"actor":       {"actor_name", textField},
	"actor_kind":  {"actor_kind", textField},
	"method":      {"auth_method", textField},
	"token":       {"token_name", textField},
	"action":      {"action", textField},
	"result":      {"outcome", textField},
	"target":      {"target_name", textField},
	"target_type": {"target_type", textField},
	"target_id":   {"target_id", textField},
	"ip":          {"client_ip", textField},
	"status":      {"status", numField},
	"code":        {"error_code", textField},
}

// A details path segment holds what a bare word can (#317): letters,
// decimal digits, combining marks and zero-width joiners in any script,
// and `_`.
var jsonPathRE = regexp.MustCompile(`^[\p{L}\p{Nd}\p{Mn}\p{Mc}\x{200C}\x{200D}_]+(\.[\p{L}\p{Nd}\p{Mn}\p{Mc}\x{200C}\x{200D}_]+)*$`)

// Compiled is a SQLite WHERE fragment with its bound arguments.
type Compiled struct {
	Where string
	Args  []any
}

// CompileQuery parses q with Logpond's search syntax and compiles it
// for audit_events. An empty query compiles to an empty fragment.
func CompileQuery(q string) (Compiled, error) {
	if len(q) > MaxQueryBytes {
		return Compiled{}, QueryError{Col: MaxQueryBytes, Msg: fmt.Sprintf("query is longer than %d bytes", MaxQueryBytes)}
	}
	res, err := parser.Parse(q)
	if err != nil {
		var pe parser.ParseError
		if errors.As(err, &pe) {
			return Compiled{}, QueryError{Col: pe.Col, Msg: pe.Msg}
		}
		return Compiled{}, QueryError{Col: 1, Msg: err.Error()}
	}
	var c compiler
	var parts []string
	if res.Filter != nil {
		if err := query.Validate(res.Filter); err != nil {
			if errors.Is(err, query.ErrFilterTooDeep) {
				return Compiled{}, ErrFilterTooDeep
			}
			return Compiled{}, QueryError{Col: 1, Msg: err.Error()}
		}
		s, err := c.node(res.Filter, q)
		if err != nil {
			return Compiled{}, err
		}
		parts = append(parts, s)
	}
	// Each free-text term must match on its own (#321), as in the log
	// search.
	if s := c.search(res.Search); s != "1" {
		parts = append(parts, s)
	}
	return Compiled{Where: strings.Join(parts, " AND "), Args: c.args}, nil
}

type compiler struct {
	args []any
}

func (c *compiler) node(n query.Node, src string) (string, error) {
	switch x := n.(type) {
	case query.Group:
		var parts []string
		for _, ch := range x.Children {
			s, err := c.node(ch, src)
			if err != nil {
				return "", err
			}
			parts = append(parts, s)
		}
		joiner := " AND "
		if x.Op == query.OpOr {
			joiner = " OR "
		}
		s := "(" + strings.Join(parts, joiner) + ")"
		if x.Not {
			s = "NOT " + s
		}
		return s, nil
	case query.Leaf:
		return c.leaf(x, src)
	}
	return "", QueryError{Col: 1, Msg: fmt.Sprintf("unknown node %T", n)}
}

func colOf(src, field string) int {
	if i := strings.Index(src, field); i >= 0 {
		return i + 1
	}
	return 1
}

func (c *compiler) leaf(l query.Leaf, src string) (string, error) {
	if l.Op == query.OpSearch {
		s, _ := l.Value.(string)
		return c.search(s), nil
	}
	if l.Field == "message" {
		v := textValue(l.Value)
		return c.freeText(v), nil
	}
	var expr string
	var kind fieldKind
	if strings.HasPrefix(l.Field, query.AttributePrefix) {
		path := strings.TrimPrefix(l.Field, query.AttributePrefix)
		if !jsonPathRE.MatchString(path) {
			return "", QueryError{Col: colOf(src, "@"+path), Msg: fmt.Sprintf("unsupported details path @%s", path)}
		}
		c.args = append(c.args, "$."+path)
		expr = "json_extract(details_json, ?)"
		kind = numField // allows ranges; text comparisons still work
		return c.compare(l, expr, kind, true)
	}
	f, ok := fields[l.Field]
	if !ok {
		return "", QueryError{Col: colOf(src, l.Field), Msg: fmt.Sprintf("unknown field %q for the audit log", l.Field)}
	}
	return c.compare(l, f.col, f.kind, false)
}

// compare compiles one leaf over expr. Negations and comparisons run
// over COALESCE, so rows where the column is NULL behave as empty
// (-target:foo keeps sign-in rows with no target).
func (c *compiler) compare(l query.Leaf, expr string, kind fieldKind, isJSON bool) (string, error) {
	nocase := " COLLATE NOCASE"
	if l.CaseSensitive {
		nocase = ""
	}
	isResult := expr == "outcome"
	value := func(v any) any {
		if kind == numField && !isJSON {
			if f, ok := toNumber(v); ok {
				return f
			}
			return v
		}
		if isJSON {
			if _, ok := toNumber(v); ok {
				return v
			}
		}
		s := textValue(v)
		if isResult && strings.EqualFold(s, "failed") {
			s = OutcomeFailure
		}
		return s
	}
	safe := "COALESCE(" + expr + ", '')"
	if kind == numField && !isJSON {
		safe = "COALESCE(" + expr + ", -1)"
	}
	if isJSON {
		safe = expr
	}
	switch l.Op {
	case query.OpExists:
		return expr + " IS NOT NULL", nil
	case query.OpEq, query.OpNeq:
		if kind == numField && !isJSON {
			if _, ok := toNumber(l.Value); !ok {
				return "", QueryError{Col: 1, Msg: fmt.Sprintf("%v is not a number", l.Value)}
			}
			nocase = ""
		}
		v := value(l.Value)
		if _, isNum := v.(float64); isNum {
			nocase = ""
		}
		c.args = append(c.args, v)
		op := " = ?"
		if l.Op == query.OpNeq {
			op = " != ?"
		}
		return safe + op + nocase, nil
	case query.OpIn, query.OpNotIn:
		arr, _ := l.Value.([]any)
		if len(arr) == 0 {
			return "", QueryError{Col: 1, Msg: "empty value list"}
		}
		for _, v := range arr {
			c.args = append(c.args, value(v))
		}
		if kind == numField && !isJSON {
			nocase = ""
		}
		op := " IN ("
		if l.Op == query.OpNotIn {
			op = " NOT IN ("
		}
		return safe + nocase + op + "?" + strings.Repeat(", ?", len(arr)-1) + ")", nil
	case query.OpContains, query.OpStartsWith:
		pat := escapeLike(textValue(l.Value)) + "%"
		if l.Op == query.OpContains {
			pat = "%" + pat
		}
		c.args = append(c.args, pat)
		return "COALESCE(CAST(" + expr + " AS TEXT), '') LIKE ? ESCAPE '\\'", nil
	case query.OpGt, query.OpGte, query.OpLt, query.OpLte:
		if kind != numField {
			return "", QueryError{Col: 1, Msg: fmt.Sprintf("%s comparisons work only on status and @ paths", l.Op)}
		}
		n, ok := toNumber(l.Value)
		if !ok {
			return "", QueryError{Col: 1, Msg: fmt.Sprintf("%v is not a number", l.Value)}
		}
		c.args = append(c.args, n)
		ops := map[query.Op]string{query.OpGt: " > ?", query.OpGte: " >= ?", query.OpLt: " < ?", query.OpLte: " <= ?"}
		return expr + ops[l.Op], nil
	}
	return "", QueryError{Col: 1, Msg: fmt.Sprintf("unsupported operator %q", l.Op)}
}

// search matches every term of a search (#321), each with freeText or
// wildcardText; "1" (true) when it has no terms.
func (c *compiler) search(s string) string {
	var parts []string
	for _, t := range query.SearchTerms(s) {
		parts = append(parts, c.termText(t))
	}
	if len(parts) == 0 {
		return "1"
	}
	return strings.Join(parts, " AND ")
}

// termText matches a free-text term against the action, who, target and
// details through termFunc, so every term, plain or wildcard, folds case
// as the log search and live tail do (#321).
func (c *compiler) termText(t query.SearchTerm) string {
	wild := int64(0)
	if t.Wildcard {
		wild = 1
	}
	for range 4 {
		c.args = append(c.args, t.Text, wild)
	}
	f := termFunc
	return "(" + f + "(?, ?, action) OR " + f + "(?, ?, actor_name) OR " + f + "(?, ?, COALESCE(target_name, '')) OR " + f + "(?, ?, COALESCE(details_json, '')))"
}

// freeText matches the action, who, target and details.
func (c *compiler) freeText(t string) string {
	pat := "%" + escapeLike(t) + "%"
	c.args = append(c.args, pat, pat, pat, pat)
	return `(action LIKE ? ESCAPE '\' OR actor_name LIKE ? ESCAPE '\' OR COALESCE(target_name, '') LIKE ? ESCAPE '\' OR COALESCE(details_json, '') LIKE ? ESCAPE '\')`
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

// textValue turns a parsed value back into text: the parser coerces
// numeric-looking tokens (target_id:123, ip:10) into numbers.
func textValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	case nil:
		return ""
	}
	return fmt.Sprint(v)
}

func toNumber(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	}
	return 0, false
}
