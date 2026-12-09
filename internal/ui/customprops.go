package ui

import (
	"regexp"
	"sort"
)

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
)

// missingCustomProps lists, sorted, the custom properties a source reads
// with a fallback-free var() that no source defines. sources is every
// first-party file that can name a property: the CSS and JS sources and
// the templates. Every token lives in Logpond's own stylesheet
// (00-base.css), so a typo, or a token a change removed while something
// still reads it, shows up here instead of rendering unstyled.
func missingCustomProps(sources []string) []string {
	defined := map[string]bool{}
	for _, src := range sources {
		for _, m := range customPropDefPattern.FindAllStringSubmatch(src, -1) {
			defined[m[1]] = true
		}
		for _, m := range customPropStringPattern.FindAllStringSubmatch(src, -1) {
			defined[m[1]] = true
		}
	}
	seen := map[string]bool{}
	var missing []string
	for _, src := range sources {
		for _, m := range varRefPattern.FindAllStringSubmatch(src, -1) {
			name := m[1]
			if defined[name] || seen[name] {
				continue
			}
			seen[name] = true
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	return missing
}
