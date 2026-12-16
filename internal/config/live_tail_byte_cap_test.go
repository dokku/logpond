package config

import (
	"strings"
	"testing"
)

// live_tail.byte_cap (#142): 1MiB by default, and when set empty in the
// environment; a value under 16KiB, a negative one or garbage is
// refused.
func TestLiveTailByteCap(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", "")
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if n := c.LiveTail.ByteCapBytes(); n != 1<<20 {
		t.Errorf("default = %d, want 1MiB", n)
	}
	for env, want := range map[string]int64{"": 1 << 20, "16KiB": 16 << 10, "256KiB": 256 << 10, "4MiB": 4 << 20} {
		t.Setenv("LOGPOND_LIVE_TAIL_BYTE_CAP", env)
		c, err := Load("")
		if err != nil {
			t.Fatalf("%q: %v", env, err)
		}
		if n := c.LiveTail.ByteCapBytes(); n != want {
			t.Errorf("%q = %d, want %d", env, n, want)
		}
	}
	for _, bad := range []string{"0", "16383", "-1", "lots"} {
		t.Setenv("LOGPOND_LIVE_TAIL_BYTE_CAP", bad)
		if _, err := Load(""); err == nil || !strings.Contains(err.Error(), "live_tail.byte_cap") {
			t.Errorf("%q: err = %v, want refused", bad, err)
		}
	}
}
