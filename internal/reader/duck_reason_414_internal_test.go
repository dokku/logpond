package reader

import (
	"errors"
	"testing"
)

// #414: a DuckDB error keeps its reason when a file's name holds a
// newline, and loses the SQL and the advice on settings.
func TestDuckReason414(t *testing.T) {
	for in, want := range map[string]string{
		"IO Error: x": "IO Error: x",
		"Error: file \"a\nb\": bad footer\n\nLINE 1: SELECT 'a\nb'\n        ^": "Error: file \"a\nb\": bad footer",
		"Binder Error: no c\nCandidate bindings: d\n\nLINE 12: SELECT c":       "Binder Error: no c\nCandidate bindings: d",
		"Out of Memory Error: x\n\nPossible solutions:\n* Reducing":            "Out of Memory Error: x",
		"Error: \"a\n\nLINE 1: b\": bad\n\nLINE 1: SELECT":                     "Error: \"a\n\nLINE 1: b\": bad",
	} {
		if got := duckReason(errors.New(in)); got != want {
			t.Errorf("duckReason(%q) = %q, want %q", in, got, want)
		}
	}
}
