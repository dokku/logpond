package parser

import (
	"strings"

	"github.com/dokku/logpond/internal/query"
)

// FreeTextChanges reports why a saved query's results may differ since
// #321 changed free text, given its stored `q` and raw `search`; nil
// when nothing it holds reads differently. Before #321 the top-level
// words of q and the raw search were joined into one literal phrase, a
// word under OR or NOT matched the message alone, and `*`, `?` and `\`
// were literal characters in free text. The reasons:
//
//   - "terms": two or more free-text terms between the raw search and
//     q's top level, which each match on their own now;
//   - "padded phrase": q's lone phrase starts or ends with whitespace,
//     which some paths trimmed before;
//   - "nested term": a word or phrase under OR or NOT, which now reads
//     the raw line as well as the message;
//   - "wildcard": a word with an unescaped `*` or `?`, including a word
//     of only stars, which matched a literal `*` and now matches all;
//   - "search syntax": the raw search holds a quote or a backslash,
//     which it took literally before;
//   - "no longer parses": q is an error now.
func FreeTextChanges(q, search string) []string {
	var reasons []string
	add := func(r string) {
		for _, have := range reasons {
			if have == r {
				return
			}
		}
		reasons = append(reasons, r)
	}
	raw := query.AllSearchTerms(search)
	if strings.ContainsAny(search, `"\`) {
		add("search syntax")
	}
	for _, t := range raw {
		if t.Wildcard {
			add("wildcard")
		}
	}
	// A word of only stars is no term now, so it is gone from raw.
	if query.HasStarWord(search) {
		add("wildcard")
	}
	terms := len(raw)
	if strings.TrimSpace(q) != "" {
		res, p, err := parse(q, true)
		if err != nil {
			add("no longer parses")
		} else {
			if p.starWords > 0 {
				add("wildcard")
			}
			top := query.AllSearchTerms(res.Search)
			terms += len(top)
			for _, t := range top {
				if t.Wildcard {
					add("wildcard")
				}
			}
			if len(raw) == 0 && len(top) == 1 && !top[0].Wildcard {
				if s := top[0].Text; strings.TrimSpace(s) != s {
					add("padded phrase")
				}
			}
			walkSearchLeaves(res.Filter, func(s string) {
				add("nested term")
				for _, t := range query.AllSearchTerms(s) {
					if t.Wildcard {
						add("wildcard")
					}
				}
			})
		}
	}
	if terms >= 2 {
		add("terms")
	}
	return reasons
}

func walkSearchLeaves(n query.Node, fn func(string)) {
	switch x := n.(type) {
	case query.Group:
		for _, c := range x.Children {
			walkSearchLeaves(c, fn)
		}
	case query.Leaf:
		if x.Op == query.OpSearch {
			s, _ := x.Value.(string)
			fn(s)
		}
	}
}
