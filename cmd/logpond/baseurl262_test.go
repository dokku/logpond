package main

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/audit"
)

// #262: a reload to an alerts.base_url holding credentials is refused,
// and neither the error, the POST /api/admin/reload body nor a SIGHUP
// reload's audit record shows them.

func baseURLYaml(baseURL string) string {
	return "alerts:\n  base_url: \"" + baseURL + "\"\n"
}

func TestReload_BaseURLRefusedRedacted(t *testing.T) {
	h := setup207(t, baseURLYaml("https://logs.example"))
	cur := h.r.current

	for in, shown := range map[string]string{
		"base-user:base-pass3@logs:8080":            "***@logs:8080",
		"https://base-user:base-pass4@logs.example": "https://***@logs.example",
		"https://logs.example/?token=base-tok5":     "https://logs.example/?token=***",
	} {
		check := func(what, msg string) {
			t.Helper()
			if !strings.Contains(msg, "alerts.base_url") || !strings.Contains(msg, shown) || strings.Contains(msg, "base-") {
				t.Fatalf("%q: %s: %q", in, what, msg)
			}
			if h.r.current != cur {
				t.Fatalf("%q: %s applied the reload", in, what)
			}
		}
		h.write(t, baseURLYaml(in))

		for _, dryRun := range []bool{true, false} {
			_, _, err := h.r.Reload(context.Background(), dryRun)
			if err == nil {
				t.Fatalf("%q: dry run %v: reloaded", in, dryRun)
			}
			check("Reload", err.Error())
		}

		rr := serveReload(h, context.Background(), `{}`)
		if rr.Code == http.StatusOK {
			t.Fatalf("%q: POST /api/admin/reload = 200", in)
		}
		check("POST /api/admin/reload body", rr.Body.String())

		var events []audit.Event
		h.r.recordAudit = func(_ context.Context, ev audit.Event) { events = append(events, ev) }
		h.r.ReloadFromSignal(context.Background())
		if len(events) != 1 || events[0].Outcome != audit.OutcomeFailure || events[0].Code != "" {
			t.Fatalf("%q: SIGHUP audit events = %+v", in, events)
		}
		msg, _ := events[0].Details["error"].(string)
		check("SIGHUP audit error", msg)
	}
}
