package ui

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// openPropsPath is the vendored Open Props stylesheet, relative to
// static/. The server serves a trimmed copy at the same path.
const openPropsPath = "vendor/open-props.min.css"

var (
	// customPropPattern matches any custom property name.
	customPropPattern = regexp.MustCompile(`--[A-Za-z0-9_-]+`)
	// varRefPattern matches a var() reference without a fallback, whose
	// property has to be defined somewhere.
	varRefPattern = regexp.MustCompile(`var\(\s*(--[A-Za-z0-9_-]+)\s*\)`)
	// customPropDefPattern matches a custom property set in CSS or an
	// inline style attribute ("--name: value").
	customPropDefPattern = regexp.MustCompile(`(--[A-Za-z0-9_-]+)\s*:`)
	// customPropStringPattern matches a custom property named in a JS
	// string, such as el.style.setProperty("--name", value).
	customPropStringPattern = regexp.MustCompile("[\"'`](--[A-Za-z0-9_-]+)[\"'`]")
	// keyframesPattern reads the name from an @keyframes prelude.
	keyframesPattern = regexp.MustCompile(`^@keyframes\s+([A-Za-z0-9_-]+)$`)
	// identPattern matches a CSS identifier, to find keyframe names.
	identPattern = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_-]*`)
)

// trimOpenProps returns the Open Props stylesheet with only the custom
// properties Logpond uses, plus the ones those depend on. sources is
// every first-party file that can name a property: the CSS and JS
// sources and the templates.
//
// A property is kept when its name appears anywhere in sources, so a
// token set from a template's style attribute or from JS is kept too.
// Keyframes are kept when a kept property or a source names them, and
// rules the trimmer does not recognise are kept as they are.
//
// It fails when a source reads a property with var(--name) and no
// fallback that neither Open Props nor any source defines, so a typo or
// an Open Props upgrade that drops a token stops the server at startup
// instead of rendering unstyled.
func trimOpenProps(openProps []byte, sources []string) ([]byte, error) {
	rules, err := parseCSSRules(string(openProps))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", openPropsPath, err)
	}

	// Every property Open Props defines, with the text of each of its
	// values (a property can be set in more than one block, such as a
	// dark-mode override).
	defined := map[string][]string{}
	var collect func([]cssRule)
	collect = func(rs []cssRule) {
		for _, r := range rs {
			switch {
			case isAtBlock(r.prelude):
				nested, err := parseCSSRules(r.body)
				if err == nil {
					collect(nested)
				}
			case !strings.HasPrefix(r.prelude, "@"):
				for _, d := range splitDeclarations(r.body) {
					if name, value, ok := customPropDecl(d); ok {
						defined[name] = append(defined[name], value)
					}
				}
			}
		}
	}
	collect(rules)

	if missing := missingCustomProps(sources, defined); len(missing) > 0 {
		return nil, fmt.Errorf("custom properties read with var() but defined neither by Open Props nor by Logpond: %s", strings.Join(missing, ", "))
	}

	// The properties to keep: every name the sources mention, then
	// everything those properties' values refer to, until nothing new
	// turns up.
	keep := map[string]bool{}
	var queue []string
	add := func(name string) {
		if _, ok := defined[name]; ok && !keep[name] {
			keep[name] = true
			queue = append(queue, name)
		}
	}
	for _, src := range sources {
		for _, name := range customPropPattern.FindAllString(src, -1) {
			add(name)
		}
	}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		for _, value := range defined[name] {
			for _, ref := range customPropPattern.FindAllString(value, -1) {
				add(ref)
			}
		}
	}

	// Identifiers that may name a keyframes rule: any word in the
	// sources or in a kept property's value.
	words := map[string]bool{}
	addWords := func(s string) {
		for _, w := range identPattern.FindAllString(s, -1) {
			words[w] = true
		}
	}
	for _, src := range sources {
		addWords(src)
	}
	for name := range keep {
		for _, value := range defined[name] {
			addWords(value)
		}
	}

	var out strings.Builder
	writeTrimmedRules(&out, rules, keep, words)
	return []byte(out.String()), nil
}

// missingCustomProps lists, sorted, the properties a source reads with a
// fallback-free var() that nothing defines.
func missingCustomProps(sources []string, openProps map[string][]string) []string {
	local := map[string]bool{}
	for _, src := range sources {
		for _, m := range customPropDefPattern.FindAllStringSubmatch(src, -1) {
			local[m[1]] = true
		}
		for _, m := range customPropStringPattern.FindAllStringSubmatch(src, -1) {
			local[m[1]] = true
		}
	}
	seen := map[string]bool{}
	var missing []string
	for _, src := range sources {
		for _, m := range varRefPattern.FindAllStringSubmatch(src, -1) {
			name := m[1]
			if _, ok := openProps[name]; ok || local[name] || seen[name] {
				continue
			}
			seen[name] = true
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	return missing
}

// writeTrimmedRules writes the rules back, keeping only the wanted
// declarations and keyframes and dropping blocks left empty.
func writeTrimmedRules(out *strings.Builder, rules []cssRule, keep, words map[string]bool) {
	for _, r := range rules {
		switch {
		case isAtBlock(r.prelude):
			nested, err := parseCSSRules(r.body)
			if err != nil {
				writeRule(out, r.prelude, r.body)
				continue
			}
			var inner strings.Builder
			writeTrimmedRules(&inner, nested, keep, words)
			if inner.Len() > 0 {
				writeRule(out, r.prelude, inner.String())
			}
		case strings.HasPrefix(r.prelude, "@keyframes"):
			m := keyframesPattern.FindStringSubmatch(r.prelude)
			if m == nil || words[m[1]] {
				writeRule(out, r.prelude, r.body)
			}
		case strings.HasPrefix(r.prelude, "@"):
			writeRule(out, r.prelude, r.body)
		default:
			var decls []string
			for _, d := range splitDeclarations(r.body) {
				if name, _, ok := customPropDecl(d); ok && !keep[name] {
					continue
				}
				decls = append(decls, d)
			}
			if len(decls) > 0 {
				writeRule(out, r.prelude, strings.Join(decls, ";"))
			}
		}
	}
}

func writeRule(out *strings.Builder, prelude, body string) {
	out.WriteString(prelude)
	out.WriteByte('{')
	out.WriteString(body)
	out.WriteByte('}')
}

// isAtBlock reports whether a rule's body holds nested rules.
func isAtBlock(prelude string) bool {
	return strings.HasPrefix(prelude, "@media") || strings.HasPrefix(prelude, "@supports") || strings.HasPrefix(prelude, "@layer")
}

// customPropDecl splits "--name:value" into its parts.
func customPropDecl(d string) (name, value string, ok bool) {
	d = strings.TrimSpace(d)
	if !strings.HasPrefix(d, "--") {
		return "", "", false
	}
	i := strings.IndexByte(d, ':')
	if i < 0 {
		return "", "", false
	}
	return strings.TrimSpace(d[:i]), d[i+1:], true
}

// cssRule is one "prelude{body}" rule.
type cssRule struct {
	prelude string
	body    string
}

// parseCSSRules splits a stylesheet, or the body of an at-rule block,
// into its top-level rules. It understands strings, comments and nested
// braces, which is all a minified stylesheet of custom properties and
// keyframes needs.
func parseCSSRules(s string) ([]cssRule, error) {
	var rules []cssRule
	start := 0
	for i := 0; i < len(s); {
		switch c := s[i]; {
		case c == '"' || c == '\'':
			i = skipCSSString(s, i)
		case c == '/' && i+1 < len(s) && s[i+1] == '*':
			end := strings.Index(s[i+2:], "*/")
			if end < 0 {
				return nil, fmt.Errorf("unterminated comment")
			}
			if strings.TrimSpace(s[start:i]) == "" {
				start = i + 2 + end + 2
			}
			i += 2 + end + 2
		case c == '{':
			end, err := matchBrace(s, i)
			if err != nil {
				return nil, err
			}
			rules = append(rules, cssRule{prelude: strings.TrimSpace(s[start:i]), body: s[i+1 : end]})
			i = end + 1
			start = i
		case c == '}':
			return nil, fmt.Errorf("unbalanced '}' at offset %d", i)
		default:
			i++
		}
	}
	if rest := strings.TrimSpace(s[start:]); rest != "" {
		return nil, fmt.Errorf("unexpected trailing text %q", truncate(rest, 40))
	}
	return rules, nil
}

// matchBrace returns the index of the '}' closing the '{' at open.
func matchBrace(s string, open int) (int, error) {
	depth := 0
	for i := open; i < len(s); {
		switch c := s[i]; {
		case c == '"' || c == '\'':
			i = skipCSSString(s, i)
			continue
		case c == '/' && i+1 < len(s) && s[i+1] == '*':
			end := strings.Index(s[i+2:], "*/")
			if end < 0 {
				return 0, fmt.Errorf("unterminated comment")
			}
			i += 2 + end + 2
			continue
		case c == '{':
			depth++
		case c == '}':
			depth--
			if depth == 0 {
				return i, nil
			}
		}
		i++
	}
	return 0, fmt.Errorf("unbalanced '{' at offset %d", open)
}

// splitDeclarations splits a declaration block at its top-level
// semicolons, leaving ones inside strings and parentheses (such as a
// data: URL) alone. Empty declarations are dropped.
func splitDeclarations(body string) []string {
	var decls []string
	depth, start := 0, 0
	for i := 0; i < len(body); {
		switch c := body[i]; c {
		case '"', '\'':
			i = skipCSSString(body, i)
			continue
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ';':
			if depth == 0 {
				if d := strings.TrimSpace(body[start:i]); d != "" {
					decls = append(decls, d)
				}
				start = i + 1
			}
		}
		i++
	}
	if d := strings.TrimSpace(body[start:]); d != "" {
		decls = append(decls, d)
	}
	return decls
}

// skipCSSString returns the index just past the string starting at i.
func skipCSSString(s string, i int) int {
	quote := s[i]
	for j := i + 1; j < len(s); j++ {
		switch s[j] {
		case '\\':
			j++
		case quote:
			return j + 1
		}
	}
	return len(s)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
