package ui

import "testing"

// #317: the word under the cursor may hold letters outside ASCII, so
// `café` is completed as `café` rather than as an empty partial that
// offers every field (and Enter used to insert one after the word).
func TestClassifySuggestContext_NonASCIIWords(t *testing.T) {
	cases := []struct {
		name    string
		q       string
		kind    suggestContextKind
		field   string
		partial string
	}{
		{"ascii_word", "cafe", sctxField, "", "cafe"},
		{"latin_word", "café", sctxField, "", "café"},
		{"cyrillic_after_predicate", "service:api Привет", sctxField, "", "Привет"},
		{"cjk_value", "service:東京", sctxValue, "service", "東京"},
		{"attribute_value", "@café.名前:x", sctxValue, "attributes.café.名前", "x"},
		{"decomposed", "cafe\u0301", sctxField, "", "cafe\u0301"},
		{"emoji_ends_word", "🔥ab", sctxField, "", "ab"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifySuggestContext(tc.q, len(tc.q))
			if got.kind != tc.kind || got.field != tc.field || got.partial != tc.partial {
				t.Errorf("classifySuggestContext(%q) = %+v, want kind %d field %q partial %q", tc.q, got, tc.kind, tc.field, tc.partial)
			}
		})
	}
}
