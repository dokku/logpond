package config

import (
	"strings"
	"testing"
)

// query.result_body_limit (#142): 4KiB by default, and when set empty
// in the environment; 0 turns cutting off; a non-zero value under 256
// bytes, a negative one or garbage is refused.
func TestResultBodyLimit(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", "")
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if n := c.Query.ResultBodyLimitBytes(); n != 4096 {
		t.Errorf("default = %d, want 4096", n)
	}
	for env, want := range map[string]int64{"": 4096, "0": 0, "256": 256, "8KiB": 8192, "1MB": 1 << 20} {
		t.Setenv("LOGPOND_QUERY_RESULT_BODY_LIMIT", env)
		c, err := Load("")
		if err != nil {
			t.Fatalf("%q: %v", env, err)
		}
		if n := c.Query.ResultBodyLimitBytes(); n != want {
			t.Errorf("%q = %d, want %d", env, n, want)
		}
	}
	for _, bad := range []string{"255", "1", "-1", "lots"} {
		t.Setenv("LOGPOND_QUERY_RESULT_BODY_LIMIT", bad)
		if _, err := Load(""); err == nil || !strings.Contains(err.Error(), "query.result_body_limit") {
			t.Errorf("%q: err = %v, want refused", bad, err)
		}
	}
}
