package main

import (
	"net/http"
	"strings"
	"testing"
)

// #237: removing a source from the file while its
// LOGPOND_INGEST_TOKEN__<name> is set refuses the reload, dry run or
// not, and the source keeps its old extraction rules and tokens.
func TestReload237_SourceRemovedWithEnvToken(t *testing.T) {
	const envTok = "lpk_live_from_env"
	t.Setenv("LOGPOND_INGEST_TOKEN__fluentbit", envTok)
	h := setup197(t, src197Web+src197Fluentbit)
	h.write(t, src197Web)

	for _, body := range []string{`{"dry_run": true}`, ""} {
		rr := h.post(t, body)
		if rr.Code == http.StatusOK {
			t.Fatalf("reload %q succeeded with fluentbit removed and its env token set: %s", body, rr.Body.String())
		}
		got := rr.Body.String()
		if !strings.Contains(got, "LOGPOND_INGEST_TOKEN__fluentbit") {
			t.Errorf("reload %q response does not name the variable: %s", body, got)
		}
		if strings.Contains(got, envTok) || strings.Contains(got, tok197) {
			t.Errorf("reload %q response leaks a token: %s", body, got)
		}
	}

	if code := h.code(t, "fluentbit", ""); code != http.StatusUnauthorized {
		t.Fatalf("fluentbit without a token = %d, want 401", code)
	}
	code, evs := h.ingest(t, "fluentbit", envTok, `{"kubernetes":{"container_name":"api"},"log":"hello"}`)
	if code != http.StatusAccepted || len(evs) != 1 {
		t.Fatalf("fluentbit with its env token = %d, %d events; want 202 and 1", code, len(evs))
	}
	if evs[0].Service != "api" {
		t.Fatalf("service = %q, want the old rule's %q", evs[0].Service, "api")
	}
}
