package parser

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/query"
)

// Result is the output of Parse.
//
// Filter is nil when the input contained only free-text or was empty.
// Search holds the top-level free-text terms in source order, in the
// search syntax query.SearchTerms reads (#321), each as
// query.FormatSearchTerm writes it, one space apart, so each word and
// each phrase is its own term; "" if none. A word or phrase under OR or
// NOT is a search leaf in Filter instead. Warnings collects non-fatal
// observations (slow field wildcards, non-core bare fields).
type Result struct {
	Filter   query.Node
	Search   string
	Warnings []string
}

// ParseError is returned for malformed inputs. Col is the 1-based
// column at which the error was detected; the API layer maps this onto
// `details.column` in the `invalid_query_syntax` error envelope.
type ParseError struct {
	Col int
	Msg string
}

func (e ParseError) Error() string { return fmt.Sprintf("col %d: %s", e.Col, e.Msg) }

// Parse parses a Datadog-style search bar string. An empty or
// whitespace-only input yields the zero-value Result.
func Parse(input string) (Result, error) {
	res, _, err := parse(input, false)
	return res, err
}

// ParseStored parses a stored query, such as an alert's saved query.
// A free-text wildcard word over the limits (query.CheckWildcard) is no
// error there: it matches as its literal text, as it did before #321
// made it a wildcard, so a query saved then keeps running.
func ParseStored(input string) (Result, error) {
	res, _, err := parse(input, true)
	return res, err
}

func parse(input string, stored bool) (Result, *parser, error) {
	toks, err := tokenize(input)
	if err != nil {
		var le lexErr
		if errors.As(err, &le) {
			return Result{}, nil, ParseError{Col: le.Col, Msg: le.Msg}
		}
		return Result{}, nil, ParseError{Col: 1, Msg: err.Error()}
	}
	p := &parser{toks: toks, stored: stored}
	if p.peek().kind == tkEOF {
		return Result{Warnings: []string{}}, p, nil
	}
	root, err := p.parseDisjunction()
	if err != nil {
		return Result{}, nil, err
	}
	if p.peek().kind != tkEOF {
		t := p.peek()
		return Result{}, nil, ParseError{Col: t.col, Msg: fmt.Sprintf("unexpected token %s", describeToken(t))}
	}
	filter, search := p.finalize(root)
	warnings := p.warnings
	if warnings == nil {
		warnings = []string{}
	}
	return Result{Filter: filter, Search: search, Warnings: warnings}, p, nil
}

// pNode is the parser's internal tree. It carries pTerm (a free-text
// term) alongside pGroup and pLeaf so the final lifting pass can decide
// whether each term belongs in the `search` field or compiled into a
// `message contains` leaf.
type pNode interface{ isPNode() }

type pGroup struct {
	op       query.GroupOp
	not      bool
	children []pNode
	// flat is set on AND groups produced by a multi-factor conjunction
	// (a sequence of factors joined by explicit/implicit AND). The
	// finalize pass unwraps a flat root so the outer AND envelope is
	// flat rather than doubly-nested — `service:api level:error`
	// produces `AND[service, level]` rather than `AND[AND[service,
	// level]]`. AND groups built by a range expression keep flat=false
	// so their nested structure survives the outer wrap (matches the
	// §7.3.2 range example output).
	flat bool
}

func (pGroup) isPNode() {}

type pLeaf struct {
	leaf query.Leaf
}

func (pLeaf) isPNode() {}

type pTerm struct {
	value string
	// quoted is set for a quoted string, a phrase (#321).
	quoted bool
}

func (pTerm) isPNode() {}

type parser struct {
	toks     []token
	pos      int
	warnings []string
	// stored lets over-limit wildcard words through (ParseStored).
	stored bool
	// starWords counts free-text words of only stars, which match
	// everything since #321 and were the literal `*` before; the
	// startup warning reads it (FreeTextChanges).
	starWords int
	// depth is how many parentheses are open around the next token.
	depth int
}

// maxParens caps nested parentheses. The parser recurses into each, and
// a megabyte of them would overflow the stack, which ends the process
// (#416). Ones that change nothing, `((a))`, make no group, so
// query.MaxFilterDepth doesn't bound them.
const maxParens = 256

func (p *parser) peek() token { return p.toks[p.pos] }

func (p *parser) peekAt(offset int) token {
	i := p.pos + offset
	if i >= len(p.toks) {
		return p.toks[len(p.toks)-1]
	}
	return p.toks[i]
}

func (p *parser) advance() token {
	t := p.toks[p.pos]
	p.pos++
	return t
}

func (p *parser) warn(msg string) { p.warnings = append(p.warnings, msg) }

func (p *parser) peekKeyword(word string) bool {
	t := p.peek()
	return t.kind == tkIdent && strings.EqualFold(t.text, word)
}

// canStartFactor reports whether the current token can begin a new
// factor (used to detect implicit AND between predicates).
func (p *parser) canStartFactor() bool {
	t := p.peek()
	switch t.kind {
	case tkEOF, tkRParen, tkRBracket, tkRBrace, tkComma:
		return false
	case tkIdent:
		if strings.EqualFold(t.text, "OR") || strings.EqualFold(t.text, "AND") || strings.EqualFold(t.text, "TO") {
			return false
		}
		return true
	case tkLParen, tkString, tkAt:
		return true
	}
	return false
}

func (p *parser) parseDisjunction() (pNode, error) {
	left, err := p.parseConjunction()
	if err != nil {
		return nil, err
	}
	branches := []pNode{left}
	for p.peekKeyword("OR") {
		p.advance()
		right, err := p.parseConjunction()
		if err != nil {
			return nil, err
		}
		branches = append(branches, right)
	}
	if len(branches) == 1 {
		return branches[0], nil
	}
	return pGroup{op: query.OpOr, children: branches}, nil
}

func (p *parser) parseConjunction() (pNode, error) {
	left, err := p.parseFactor()
	if err != nil {
		return nil, err
	}
	branches := []pNode{left}
	for {
		if p.peekKeyword("AND") {
			p.advance()
			right, err := p.parseFactor()
			if err != nil {
				return nil, err
			}
			branches = append(branches, right)
			continue
		}
		if p.peekKeyword("OR") {
			break
		}
		if p.canStartFactor() {
			right, err := p.parseFactor()
			if err != nil {
				return nil, err
			}
			branches = append(branches, right)
			continue
		}
		break
	}
	if len(branches) == 1 {
		return branches[0], nil
	}
	return pGroup{op: query.OpAnd, children: branches, flat: true}, nil
}

func (p *parser) parseFactor() (pNode, error) {
	negated := false
	if p.peekKeyword("NOT") {
		p.advance()
		negated = true
	} else if p.peek().kind == tkIdent && strings.HasPrefix(p.peek().text, "-") {
		stripped := p.peek().text[1:]
		negated = true
		if stripped == "" {
			p.advance()
		} else {
			p.toks[p.pos].text = stripped
		}
	}
	atom, err := p.parseAtom()
	if err != nil {
		return nil, err
	}
	if !negated {
		return atom, nil
	}
	// Per §7.3.2's negation example, NOT is represented as
	// `{op:and, not:true, children:[atom]}` so the tree shape mirrors
	// the source query rather than folding into `neq`.
	return pGroup{op: query.OpAnd, not: true, children: []pNode{atom}}, nil
}

func (p *parser) parseAtom() (pNode, error) {
	t := p.peek()
	switch t.kind {
	case tkLParen:
		if p.depth++; p.depth > maxParens {
			return nil, ParseError{Col: t.col, Msg: fmt.Sprintf("parentheses are nested more than %d deep", maxParens)}
		}
		p.advance()
		node, err := p.parseDisjunction()
		p.depth--
		if err != nil {
			return nil, err
		}
		if p.peek().kind != tkRParen {
			return nil, ParseError{Col: p.peek().col, Msg: "expected ')'"}
		}
		p.advance()
		return node, nil
	case tkAt:
		return p.parseAttributePredicate()
	case tkIdent:
		return p.parseIdentAtom()
	case tkString:
		p.advance()
		return pTerm{value: t.text, quoted: true}, nil
	default:
		return nil, ParseError{Col: t.col, Msg: fmt.Sprintf("unexpected %s", describeToken(t))}
	}
}

var coreFields = map[string]bool{
	"service": true,
	"level":   true,
	"host":    true,
	"source":  true,
	"message": true,
}

func (p *parser) parseIdentAtom() (pNode, error) {
	t := p.peek()
	if p.peekAt(1).kind == tkColon {
		field := t.text
		if strings.Contains(field, `\`) {
			return nil, ParseError{Col: t.col, Msg: "a field name can't hold a backslash"}
		}
		if !coreFields[field] {
			p.warn(fmt.Sprintf("col %d: bare field %q is not a core field; use @%s for attribute paths", t.col, field, field))
		}
		p.advance() // ident
		p.advance() // colon
		return p.parsePredicateRHS(field)
	}
	p.advance()
	if strings.Trim(t.text, "*") == "" {
		p.starWords++
	}
	if query.HasWildcard(t.text) && !p.stored {
		if err := query.CheckWildcard(t.text); err != nil {
			return nil, ParseError{Col: t.col, Msg: err.Error()}
		}
	}
	return pTerm{value: t.text}, nil
}

func (p *parser) parseAttributePredicate() (pNode, error) {
	at := p.advance() // @
	if p.peek().kind != tkIdent {
		return nil, ParseError{Col: at.col, Msg: "expected attribute path after '@'"}
	}
	pt := p.advance()
	path := pt.text
	if strings.Contains(path, `\`) && !strings.Contains(path, `"`) {
		return nil, ParseError{Col: pt.col, Msg: "an attribute path can't hold a backslash"}
	}
	// The field holds the path's canonical form (#224), so `@a."b"` and
	// `@a.b` are one field to promoted lookups and the facet sidebar.
	canon, err := fieldpath.Canonical(path)
	if err != nil {
		msg := err.Error()
		var fe *fieldpath.Error
		if errors.As(err, &fe) {
			msg = fmt.Sprintf("attribute path %s", fe.Msg)
		}
		return nil, ParseError{Col: pt.col, Msg: msg}
	}
	field := "attributes." + canon
	if p.peek().kind != tkColon {
		// `@path` without a colon is interpreted as an exists check on
		// the attribute path. PRD's `field:*` covers the explicit form,
		// but the implicit form is the obvious shorthand.
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpExists}}, nil
	}
	p.advance() // :
	return p.parsePredicateRHS(field)
}

func (p *parser) parsePredicateRHS(field string) (pNode, error) {
	t := p.peek()
	switch t.kind {
	case tkGt:
		p.advance()
		v, err := p.parseScalar()
		if err != nil {
			return nil, err
		}
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpGt, Value: coerceValue(v)}}, nil
	case tkGte:
		p.advance()
		v, err := p.parseScalar()
		if err != nil {
			return nil, err
		}
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpGte, Value: coerceValue(v)}}, nil
	case tkLt:
		p.advance()
		v, err := p.parseScalar()
		if err != nil {
			return nil, err
		}
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpLt, Value: coerceValue(v)}}, nil
	case tkLte:
		p.advance()
		v, err := p.parseScalar()
		if err != nil {
			return nil, err
		}
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpLte, Value: coerceValue(v)}}, nil
	case tkLBracket:
		return p.parseRange(field, true)
	case tkLBrace:
		return p.parseRange(field, false)
	case tkLParen:
		return p.parseValueList(field)
	case tkIdent, tkString:
		v, _ := p.parseScalar()
		return p.makeValueLeaf(field, v), nil
	default:
		return nil, ParseError{Col: t.col, Msg: "expected value after ':'"}
	}
}

type scalar struct {
	text   string
	quoted bool
	col    int
}

func (p *parser) parseScalar() (scalar, error) {
	t := p.peek()
	if t.kind == tkString {
		p.advance()
		return scalar{text: t.text, quoted: true, col: t.col}, nil
	}
	if t.kind == tkIdent {
		p.advance()
		return scalar{text: t.text, quoted: false, col: t.col}, nil
	}
	return scalar{}, ParseError{Col: t.col, Msg: "expected value"}
}

// value is the scalar's text with a bare token's `\*`, `\?` and `\\`
// escapes resolved (#321).
func (v scalar) value() string {
	if v.quoted {
		return v.text
	}
	return query.UnescapeWord(v.text)
}

func (p *parser) makeValueLeaf(field string, v scalar) pNode {
	if v.quoted {
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpEq, Value: v.text}}
	}
	if v.text == "*" {
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpExists}}
	}
	if query.HasWildcard(v.text) {
		// Trailing `*` with no other wildcards → starts_with.
		if strings.HasSuffix(v.text, "*") {
			prefix := v.text[:len(v.text)-1]
			// The lexer only lets a backslash pair with `*`, `?` or `\`,
			// so the star is unescaped when an even run of backslashes
			// comes before it.
			n := len(prefix) - len(strings.TrimRight(prefix, `\`))
			if n%2 == 0 && !query.HasWildcard(prefix) {
				return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpStartsWith, Value: query.UnescapeWord(prefix)}}
			}
		}
		p.warn(fmt.Sprintf("col %d: non-prefix wildcard in %s will be slow", v.col, field))
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpContains, Value: stripWildcards(v.text)}}
	}
	return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpEq, Value: coerceValue(v)}}
}

// stripWildcards drops a value's unescaped `*` and `?` and resolves its
// escapes.
func stripWildcards(s string) string {
	var sb strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\\' && i+1 < len(s) && (s[i+1] == '*' || s[i+1] == '?' || s[i+1] == '\\') {
			sb.WriteByte(s[i+1])
			i++
			continue
		}
		if c == '*' || c == '?' {
			continue
		}
		sb.WriteByte(c)
	}
	return sb.String()
}

func (p *parser) parseRange(field string, inclusive bool) (pNode, error) {
	openTok := p.advance() // [ or {
	closeKind := tkRBracket
	closeLabel := "]"
	if !inclusive {
		closeKind = tkRBrace
		closeLabel = "}"
	}

	var lo, hi *scalar
	if p.peek().kind == tkIdent || p.peek().kind == tkString {
		v, err := p.parseScalar()
		if err != nil {
			return nil, err
		}
		lo = &v
	}
	if !p.peekKeyword("TO") {
		return nil, ParseError{Col: p.peek().col, Msg: "expected 'TO' in range"}
	}
	p.advance() // TO
	if p.peek().kind == tkIdent || p.peek().kind == tkString {
		v, err := p.parseScalar()
		if err != nil {
			return nil, err
		}
		hi = &v
	}
	if p.peek().kind != closeKind {
		return nil, ParseError{Col: p.peek().col, Msg: fmt.Sprintf("expected closing %q", closeLabel)}
	}
	p.advance()

	var children []pNode
	if lo != nil && lo.text != "*" {
		op := query.OpGte
		if !inclusive {
			op = query.OpGt
		}
		children = append(children, pLeaf{leaf: query.Leaf{Field: field, Op: op, Value: coerceValue(*lo)}})
	}
	if hi != nil && hi.text != "*" {
		op := query.OpLte
		if !inclusive {
			op = query.OpLt
		}
		children = append(children, pLeaf{leaf: query.Leaf{Field: field, Op: op, Value: coerceValue(*hi)}})
	}
	switch len(children) {
	case 0:
		// `[* TO *]` is functionally an existence check.
		_ = openTok
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpExists}}, nil
	case 1:
		return children[0], nil
	}
	return pGroup{op: query.OpAnd, children: children}, nil
}

func (p *parser) parseValueList(field string) (pNode, error) {
	p.advance() // (
	var values []any
	for {
		if p.peek().kind != tkIdent && p.peek().kind != tkString {
			return nil, ParseError{Col: p.peek().col, Msg: "expected value in list"}
		}
		v, _ := p.parseScalar()
		values = append(values, coerceValue(v))
		switch {
		case p.peek().kind == tkComma:
			p.advance()
			continue
		case p.peekKeyword("OR"):
			p.advance()
			continue
		}
		break
	}
	if p.peek().kind != tkRParen {
		return nil, ParseError{Col: p.peek().col, Msg: "expected ')'"}
	}
	p.advance()
	if len(values) == 1 {
		return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpEq, Value: values[0]}}, nil
	}
	return pLeaf{leaf: query.Leaf{Field: field, Op: query.OpIn, Value: values}}, nil
}

// coerceValue applies the §7.3.2 numeric-vs-string rule: bare tokens
// that parse as int or float become numbers; quoted strings stay
// strings.
func coerceValue(v scalar) any {
	if v.quoted {
		return v.text
	}
	if n, err := strconv.ParseInt(v.text, 10, 64); err == nil {
		return n
	}
	if n, err := strconv.ParseFloat(v.text, 64); err == nil {
		return n
	}
	return v.value()
}

// finalize wraps the root in the outer AND envelope shown across the
// §7.3.2 examples, then lifts free-text terms that sit at the top
// level into the `search` string, each its own term (#321): a word as
// typed, a quoted string as query.FormatSearchTerm writes it, and a
// blank quoted string or a word of only stars dropped, since it is no
// term. Terms nested under OR/NOT become search leaves, which read
// message and raw as the top-level search does.
func (p *parser) finalize(root pNode) (query.Node, string) {
	if root == nil {
		return nil, ""
	}
	var topChildren []pNode
	if g, ok := root.(pGroup); ok && g.op == query.OpAnd && !g.not && g.flat {
		topChildren = g.children
	} else {
		topChildren = []pNode{root}
	}
	var terms []string
	var keep []pNode
	for _, c := range topChildren {
		if t, ok := c.(pTerm); ok {
			if s := t.search(); s != "" {
				terms = append(terms, s)
			}
			continue
		}
		keep = append(keep, c)
	}
	for i, c := range keep {
		keep[i] = convertNestedTerms(c)
	}
	search := strings.Join(terms, " ")
	if len(keep) == 0 {
		return nil, search
	}
	out := query.Group{Op: query.OpAnd, Children: make([]query.Node, 0, len(keep))}
	for _, c := range keep {
		out.Children = append(out.Children, compile(c))
	}
	return out, search
}

// search returns the term in the search syntax: a word as
// query.FormatSearchTerm writes the term it is (a wildcard word as
// typed, escapes kept), a quoted string as a phrase; "" for a blank
// phrase or a word of only stars, which are no term.
func (t pTerm) search() string {
	if t.quoted {
		if strings.TrimSpace(t.value) == "" {
			return ""
		}
		return query.FormatSearchTerm(query.SearchTerm{Text: t.value})
	}
	st, ok := query.WordTerm(t.value)
	if !ok {
		return ""
	}
	return query.FormatSearchTerm(st)
}

// leaf is the term as a search leaf (#321), which matches message and
// raw as the top-level search does.
func (t pTerm) leaf() query.Leaf {
	return query.Leaf{Op: query.OpSearch, Value: t.search()}
}

// convertNestedTerms walks the tree and replaces any pTerm it finds,
// one under OR or NOT, with a search leaf.
func convertNestedTerms(n pNode) pNode {
	switch x := n.(type) {
	case pGroup:
		out := pGroup{op: x.op, not: x.not, children: make([]pNode, len(x.children))}
		for i, c := range x.children {
			out.children[i] = convertNestedTerms(c)
		}
		return out
	case pTerm:
		return pLeaf{leaf: x.leaf()}
	}
	return n
}

func compile(n pNode) query.Node {
	switch x := n.(type) {
	case pLeaf:
		return x.leaf
	case pGroup:
		g := query.Group{Op: x.op, Not: x.not, Children: make([]query.Node, len(x.children))}
		for i, c := range x.children {
			g.Children[i] = compile(c)
		}
		return g
	case pTerm:
		// Unreachable in practice: finalize/convertNestedTerms handle
		// every pTerm before compile runs.
		return x.leaf()
	}
	return nil
}

func describeToken(t token) string {
	if t.kind == tkIdent || t.kind == tkString {
		return fmt.Sprintf("%q", t.text)
	}
	return fmt.Sprintf("'%s'", t.kind.String())
}
