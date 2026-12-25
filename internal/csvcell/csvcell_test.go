package csvcell

import "testing"

func TestSafe(t *testing.T) {
	for in, want := range map[string]string{
		"=SUM(A1)": "'=SUM(A1)", "+1": "'+1", "-1": "'-1", "@x": "'@x", "\tx": "'\tx", "\rx": "'\rx",
		"plain": "plain", "": "", "a=1": "a=1",
		"\x00=1+1": "'\x00=1+1", "\x00\x00@x": "'\x00\x00@x", "\x00": "\x00", "\x00a=1": "\x00a=1", "a\x00=1": "a\x00=1",
	} {
		if got := Safe(in); got != want {
			t.Errorf("Safe(%q) = %q, want %q", in, got, want)
		}
	}
}
