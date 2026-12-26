package parser

import (
	"strings"
	"testing"
)

// Deep parentheses are refused before the recursion runs out of stack,
// which would end the process (#416).
func TestParse_Parentheses416(t *testing.T) {
	for n, ok := range map[int]bool{maxParens: true, maxParens + 1: false, 1 << 20: false} {
		_, err := Parse(strings.Repeat("(", n) + "a" + strings.Repeat(")", n))
		if (err == nil) != ok {
			t.Errorf("%d parentheses: %v", n, err)
		}
	}
	// Ones side by side don't add up.
	if _, err := Parse(strings.Repeat("(a) ", maxParens+1)); err != nil {
		t.Error(err)
	}
}
