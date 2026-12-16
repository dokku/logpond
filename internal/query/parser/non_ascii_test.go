package parser

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
)

// nonASCIIWords are bare words that need more than ASCII (#317).
var nonASCIIWords = []struct {
	name string
	word string
}{
	{"latin_acute", "café"},
	{"latin_diaeresis", "naïve"},
	{"latin_upper", "CAFÉ"},
	{"cyrillic", "Привет"},
	{"cjk_han", "東京"},
	{"cjk_kana", "接続エラー"},
	{"hangul", "오류"},
	{"greek", "σφάλμα"},
	{"arabic", "خطأ"},
	{"devanagari_marks", "त्रुटि"},
	{"decomposed_acute", "cafe\u0301"},
	{"persian_zwnj", "می\u200cخواهم"},
	{"non_ascii_digits", "٤٢"},
	{"mixed_scripts", "café-東京_v2"},
	{"mixed_ascii_cyrillic", "error42ошибка"},
	{"wildcard_middle", "ca?é"},
}

func TestParse_NonASCIIBareWord_SameAsQuoted(t *testing.T) {
	for _, tc := range nonASCIIWords {
		t.Run(tc.name, func(t *testing.T) {
			bare, err := Parse(tc.word)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.word, err)
			}
			if bare.Filter != nil || bare.Search != tc.word {
				t.Errorf("Parse(%q) = filter %v, search %q; want no filter, search %q", tc.word, bare.Filter, bare.Search, tc.word)
			}
			quoted, err := Parse(`"` + tc.word + `"`)
			if err != nil {
				t.Fatalf("Parse quoted: %v", err)
			}
			if !reflect.DeepEqual(bare, quoted) {
				t.Errorf("bare %+v != quoted %+v", bare, quoted)
			}
		})
	}
}

// Every place a bare word goes parses the same as the quoted word, and
// the punctuation around it still splits it from its neighbours.
func TestParse_NonASCIIBareWord_InEveryPosition(t *testing.T) {
	cases := []struct {
		name, bare, quoted string
	}{
		{"two_terms", "café naïve", `"café" "naïve"`},
		{"term_and_predicate", "service:api Привет", `service:api "Привет"`},
		{"predicate_value", "service:café", `service:"café"`},
		{"attribute_value", "@city:東京", `@city:"東京"`},
		{"value_list", "service:(café, naïve)", `service:("café", "naïve")`},
		{"value_list_or", "service:(café OR Привет)", `service:("café" OR "Привет")`},
		{"range", "@name:[а TO я]", `@name:["а" TO "я"]`},
		{"comparison", "@name:>é", `@name:>"é"`},
		{"negated_dash", "-café", `-"café"`},
		{"negated_not", "NOT café", `NOT "café"`},
		{"or_terms", "café OR 東京", `"café" OR "東京"`},
		{"grouped", "service:api (café OR naïve)", `service:api ("café" OR "naïve")`},
		{"no_space_before_paren", "café(naïve)", `"café" ("naïve")`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bare, err := Parse(tc.bare)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.bare, err)
			}
			quoted, err := Parse(tc.quoted)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.quoted, err)
			}
			if canonical(t, bare.Filter) != canonical(t, quoted.Filter) || bare.Search != quoted.Search {
				t.Errorf("bare %q: filter %s search %q\nquoted %q: filter %s search %q",
					tc.bare, canonical(t, bare.Filter), bare.Search, tc.quoted, canonical(t, quoted.Filter), quoted.Search)
			}
			if len(bare.Warnings) != len(quoted.Warnings) {
				t.Errorf("warnings: bare %v, quoted %v", bare.Warnings, quoted.Warnings)
			}
		})
	}
}

// Non-ASCII words follow the ASCII rules for field names and
// wildcards: an @ path may hold them, a bare field is a non-core field
// with its warning, and a trailing * is a prefix.
// Only ASCII digits make a number: a value in other digits stays text,
// as its quoted form does.
func TestParse_NonASCIIDigits_StayText(t *testing.T) {
	res, err := Parse("@lat:>٥٠٠")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if leaf := mustFirstLeaf(t, res.Filter); leaf.Op != query.OpGt || leaf.Value != "٥٠٠" {
		t.Errorf("leaf = %+v (%T), want gt string ٥٠٠", leaf, leaf.Value)
	}
}

func TestParse_NonASCIIBareWord_FieldsAndWildcards(t *testing.T) {
	res, err := Parse("@café.名前:x")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if leaf := mustFirstLeaf(t, res.Filter); leaf.Field != "attributes.café.名前" || leaf.Op != query.OpEq {
		t.Errorf("leaf = %+v, want attributes.café.名前 eq", leaf)
	}
	ev := ingest.Event{Attributes: map[string]any{"café": map[string]any{"名前": "x"}}}
	if !tailMatches(res, ev) {
		t.Errorf("@café.名前:x does not match %v in the live tail", ev.Attributes)
	}

	res, err = Parse("café:x")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if leaf := mustFirstLeaf(t, res.Filter); leaf.Field != "café" {
		t.Errorf("field = %q, want café", leaf.Field)
	}
	if len(res.Warnings) != 1 || !strings.Contains(res.Warnings[0], "not a core field") {
		t.Errorf("warnings = %v, want the non-core field warning", res.Warnings)
	}

	res, err = Parse("service:café*")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if leaf := mustFirstLeaf(t, res.Filter); leaf.Op != query.OpStartsWith || leaf.Value != "café" {
		t.Errorf("leaf = %+v, want starts_with café", leaf)
	}
}

// A bare word compiles to the same search SQL and filter SQL as its
// quoted form, and the live tail matches the same events with it.
func TestParse_NonASCIIBareWord_SearchAndLiveTailSameAsQuoted(t *testing.T) {
	events := []ingest.Event{
		{Message: "Bienvenue au café", Raw: `{"msg":"Bienvenue au café"}`},
		{Message: "cafe without an accent"},
		{Message: "un café naïve"},
		{Message: "Привет, мир"},
		{Message: "接続エラー: 東京"},
		{Message: "decomposed cafe\u0301"},
		{Message: "plain ascii"},
	}
	inputs := []struct{ bare, quoted string }{
		{"café", `"café"`},
		{"café naïve", `"café" "naïve"`},
		{"Привет", `"Привет"`},
		{"東京", `"東京"`},
		{"接続エラー", `"接続エラー"`},
		{"cafe\u0301", "\"cafe\u0301\""},
		{"café OR Привет", `"café" OR "Привет"`},
		{"-東京", `-"東京"`},
	}
	for _, in := range inputs {
		t.Run(in.bare, func(t *testing.T) {
			bare, err := Parse(in.bare)
			if err != nil {
				t.Fatalf("Parse(%q): %v", in.bare, err)
			}
			quoted, err := Parse(in.quoted)
			if err != nil {
				t.Fatalf("Parse(%q): %v", in.quoted, err)
			}

			bs, qs := query.CompileSearch(bare.Search), query.CompileSearch(quoted.Search)
			if bs.SQL != qs.SQL || !reflect.DeepEqual(bs.Args, qs.Args) {
				t.Errorf("search SQL: bare %q %v, quoted %q %v", bs.SQL, bs.Args, qs.SQL, qs.Args)
			}
			if bare.Filter != nil || quoted.Filter != nil {
				bf, err := query.Compile(bare.Filter)
				if err != nil {
					t.Fatalf("Compile bare: %v", err)
				}
				qf, err := query.Compile(quoted.Filter)
				if err != nil {
					t.Fatalf("Compile quoted: %v", err)
				}
				if bf.SQL != qf.SQL || !reflect.DeepEqual(bf.Args, qf.Args) {
					t.Errorf("filter SQL: bare %q %v, quoted %q %v", bf.SQL, bf.Args, qf.SQL, qf.Args)
				}
			}

			matched := 0
			for _, ev := range events {
				b := tailMatches(bare, ev)
				if q := tailMatches(quoted, ev); b != q {
					t.Errorf("event %q: bare matches %v, quoted %v", ev.Message, b, q)
				}
				if b {
					matched++
				}
			}
			if matched == 0 {
				t.Errorf("%q matched no event", in.bare)
			}
		})
	}
}

// tailMatches applies a parse result to one event the way a live tail
// subscription does.
func tailMatches(res Result, ev ingest.Event) bool {
	if res.Filter != nil && !query.Match(res.Filter, ev) {
		return false
	}
	return res.Search == "" || query.MatchSearch(res.Search, ev)
}

// Characters that are neither letters, marks nor numbers, and bytes that
// are not UTF-8, are still errors outside quotes.
func TestParse_NonASCIIErrors(t *testing.T) {
	cases := []struct {
		name  string
		input string
		col   int
		msg   string
	}{
		{"emoji", "🔥", 1, "unexpected character"},
		{"emoji_after_word", "café🔥", 6, "unexpected character"},
		{"ideographic_full_stop", "東京。", 7, "unexpected character"},
		{"no_break_space", "café\u00a0naïve", 6, "unexpected character"},
		{"leading_zero_width_joiner", "\u200dcafé", 1, "unexpected character"},
		{"replacement_character", "\ufffd", 1, "unexpected character"},
		{"vulgar_fraction", "½", 1, "unexpected character"},
		{"superscript_digit", "x²", 2, "unexpected character"},
		{"circled_digit", "①", 1, "unexpected character"},
		{"roman_numeral", "Ⅻ", 1, "unexpected character"},
		{"keycap_emoji", "1\ufe0f\u20e3", 2, "unexpected character"},
		{"variation_selector_after_letter", "a\ufe0f", 2, "unexpected character"},
		{"leading_combining_mark", "\u0301x", 1, "unexpected character"},
		{"mark_after_dash", "-\u0301", 2, "unexpected character"},
		{"joiner_after_dash", "a-\u200db", 3, "unexpected character"},
		{"invalid_utf8_alone", "\xff", 1, "invalid UTF-8"},
		{"invalid_utf8_in_word", "caf\xffé", 4, "invalid UTF-8"},
		{"invalid_utf8_after_non_ascii", "é\xc3", 3, "invalid UTF-8"},
		{"unclosed_quote_after_word", `café "naïve`, 7, "unclosed quoted string"},
		{"colon_after_value", "service:café:x", 14, "unexpected token"},
		{"unmatched_paren", "café )", 7, "unexpected token"},
		{"dangling_colon", "café:", 7, "expected value"},
		{"at_without_path", "@:café", 1, "expected attribute path"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.input)
			var pe ParseError
			if !errors.As(err, &pe) {
				t.Fatalf("Parse(%q) err = %v, want ParseError", tc.input, err)
			}
			if pe.Col != tc.col || !strings.Contains(pe.Msg, tc.msg) {
				t.Errorf("Parse(%q) = col %d %q, want col %d containing %q", tc.input, pe.Col, pe.Msg, tc.col, tc.msg)
			}
		})
	}
}
