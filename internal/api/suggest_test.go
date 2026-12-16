package api

import (
	"testing"
)

func TestClassifyContext_Cases(t *testing.T) {
	cases := []struct {
		name    string
		q       string
		pos     int
		kind    contextKind
		field   string
		partial string
	}{
		{name: "empty", q: "", pos: 0, kind: ctxField, partial: ""},
		{name: "partial-field", q: "ser", pos: 3, kind: ctxField, partial: "ser"},
		{name: "after-colon", q: "service:", pos: 8, kind: ctxValue, field: "service", partial: ""},
		{name: "partial-value", q: "service:api", pos: 11, kind: ctxValue, field: "service", partial: "api"},
		{name: "value-list-first", q: "level:(", pos: 7, kind: ctxValue, field: "level", partial: ""},
		{name: "value-list-after-comma", q: "level:(info,", pos: 12, kind: ctxValue, field: "level", partial: ""},
		{name: "attr-after-colon", q: "@user.id:", pos: 9, kind: ctxValue, field: "attributes.user.id", partial: ""},
		{name: "combinator-after-predicate", q: "level:error ", pos: 12, kind: ctxCombinator, partial: ""},
		{name: "after-AND", q: "level:error AND ", pos: 16, kind: ctxField, partial: ""},
		// #317: a word with letters outside ASCII is one partial.
		{name: "non-ascii-word", q: "café", pos: 5, kind: ctxField, partial: "café"},
		{name: "non-ascii-after-word", q: "level:error 東京", pos: 18, kind: ctxField, partial: "東京"},
		{name: "non-ascii-value", q: "service:caf", pos: 11, kind: ctxValue, field: "service", partial: "caf"},
		{name: "non-ascii-value-whole", q: "service:café", pos: 13, kind: ctxValue, field: "service", partial: "café"},
		{name: "non-ascii-attr", q: "@café.名前:x", pos: 15, kind: ctxValue, field: "attributes.café.名前", partial: "x"},
		{name: "non-ascii-list", q: "service:(café,", pos: 15, kind: ctxValue, field: "service", partial: ""},
		{name: "emoji-ends-word", q: "🔥ab", pos: 6, kind: ctxField, partial: "ab"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := classifyContext(c.q, c.pos)
			if got.kind != c.kind {
				t.Errorf("kind = %s, want %s", got.kind, c.kind)
			}
			if got.field != c.field {
				t.Errorf("field = %q, want %q", got.field, c.field)
			}
			if got.partial != c.partial {
				t.Errorf("partial = %q, want %q", got.partial, c.partial)
			}
		})
	}
}
