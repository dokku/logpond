package audit_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/catalog"
)

func TestChange_DiffAndRedaction(t *testing.T) {
	got := audit.Change(
		map[string]any{"id": "u1", "name": "vera", "role": "viewer", "disabled": false, "password_hash": "x"},
		map[string]any{"id": "u1", "name": "vera", "role": "admin", "disabled": false, "password": "y", "url": "https://hook"},
	)
	before, _ := got["before"].(map[string]any)
	after, _ := got["after"].(map[string]any)
	if before["role"] != "viewer" || after["role"] != "admin" {
		t.Fatalf("role diff missing: %v", got)
	}
	if _, ok := before["disabled"]; ok {
		t.Errorf("unchanged key kept: %v", before)
	}
	if before["id"] != "u1" || after["name"] != "vera" {
		t.Errorf("identity keys dropped: %v", got)
	}
	for _, k := range []string{"password", "password_hash", "url"} {
		if _, ok := before[k]; ok {
			t.Errorf("secret %q kept in before", k)
		}
		if _, ok := after[k]; ok {
			t.Errorf("secret %q kept in after", k)
		}
	}
	created := audit.Change(nil, map[string]any{"name": "x", "token": "lp_secret"})
	if _, ok := created["before"]; ok {
		t.Errorf("create has a before: %v", created)
	}
	if a := created["after"].(map[string]any); a["token"] != nil {
		t.Errorf("token kept: %v", a)
	}
}

func TestSafeCell(t *testing.T) {
	for in, want := range map[string]string{
		"=SUM(A1)": "'=SUM(A1)", "+1": "'+1", "-1": "'-1", "@x": "'@x", "\tx": "'\tx",
		"plain": "plain", "": "",
	} {
		if got := audit.SafeCell(in); got != want {
			t.Errorf("SafeCell(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCompileQuery_Errors(t *testing.T) {
	if _, err := audit.CompileQuery("nosuchfield:x"); err == nil {
		t.Error("unknown field accepted")
	}
	if _, err := audit.CompileQuery("action:("); err == nil {
		t.Error("syntax error accepted")
	}
	var qe audit.QueryError
	if _, err := audit.CompileQuery("action:("); !errors.As(err, &qe) {
		t.Errorf("syntax error is %T, want QueryError", err)
	}
	if c, err := audit.CompileQuery(""); err != nil || c.Where != "" {
		t.Errorf("empty query = %+v, %v", c, err)
	}
}

// auditSeed writes a few events and returns the recorder.
func auditSeed(t *testing.T) *audittest.Rec {
	t.Helper()
	rec := audittest.New(t)
	ctx := context.Background()
	admin := audit.Actor{UserID: "u1", Name: "admin", Kind: audit.KindPerson, Method: audit.MethodSession, ClientIP: "203.0.113.7"}
	bot := audit.Actor{UserID: "u2", Name: "robot", Kind: audit.KindService, Method: audit.MethodToken, TokenName: "ci"}
	now := time.Now().UTC()
	rec.Recorder.Record(ctx, audit.Event{At: now.Add(-3 * time.Minute), Actor: &admin, Action: "user.update",
		Target: audit.Target{Type: "user", ID: "u3", Name: "vera"}, Status: 200,
		Details: audit.Change(map[string]any{"role": "viewer"}, map[string]any{"role": "admin", "café": "東京"})})
	rec.Recorder.Record(ctx, audit.Event{At: now.Add(-2 * time.Minute), Actor: &bot, Action: "saved_query.create",
		Target: audit.Target{Type: "saved_query", ID: "sq1", Name: "100% errors_today"}, Status: 201})
	rec.Recorder.Record(ctx, audit.Event{At: now.Add(-time.Minute), Actor: &audit.System, Action: "retention.run", Status: 200})
	return rec
}

func auditNames(t *testing.T, cat *catalog.Catalog, q string) []string {
	t.Helper()
	res, err := audit.Search(context.Background(), cat, audit.SearchRequest{Query: q, Facets: true})
	if err != nil {
		t.Fatalf("Search(%q): %v", q, err)
	}
	var out []string
	for _, e := range res.Events {
		out = append(out, e.Action)
	}
	return out
}

func TestSearch_Fields(t *testing.T) {
	rec := auditSeed(t)
	cases := map[string]string{
		"":                             "retention.run,saved_query.create,user.update",
		"who:admin":                    "user.update",
		"actor_kind:system":            "retention.run",
		"method:token":                 "saved_query.create",
		"token:ci":                     "saved_query.create",
		"action:user.*":                "user.update",
		"target:vera":                  "user.update",
		"ip:203.0.113.7":               "user.update",
		"status:>=201":                 "saved_query.create",
		"@after.role:admin":            "user.update",
		"@after.café:東京":               "user.update",
		"-who:admin -who:robot":        "retention.run",
		"who:admin OR who:robot":       "saved_query.create,user.update",
		"result:success who:system":    "retention.run",
		"vera":                         "user.update",
		"target:\"100% errors_today\"": "saved_query.create",
		// Each free-text word matches on its own, in any field (#321).
		"vera admin":     "user.update",
		"vera robot":     "",
		"\"vera admin\"": "",
		"-vera":          "retention.run,saved_query.create",
		"vera OR robot":  "saved_query.create,user.update",
		"v?ra":           "user.update",
		"RET*ON":         "retention.run",
		"errors_*":       "saved_query.create",
		"東*":             "user.update",
		"CAFÉ":           "user.update", // non-ASCII letters fold as in log search
		"v?ra -ret*":     "user.update",
	}
	for q, want := range cases {
		if got := strings.Join(auditNames(t, rec.Catalog, q), ","); got != want {
			t.Errorf("%q = %q, want %q", q, got, want)
		}
	}
	// LIKE wildcards in free text are literal.
	if got := auditNames(t, rec.Catalog, `"100%"`); len(got) != 1 {
		t.Errorf("free text 100%% matched %v", got)
	}
	if got := auditNames(t, rec.Catalog, `"_rrors"`); len(got) != 0 {
		t.Errorf("underscore treated as a wildcard: %v", got)
	}
}

func TestFailures_AggregateAndResultFailed(t *testing.T) {
	rec := audittest.New(t)
	ctx := context.Background()
	anon := audit.Anonymous("198.51.100.4", "198.51.100.4")
	for i := 0; i < 5; i++ {
		rec.Recorder.Record(ctx, audit.Event{Actor: &anon, Action: "auth.sign_in", Outcome: audit.OutcomeFailure,
			Status: 401, Code: "unauthorized", Pattern: "POST /login"})
	}
	// A different target does not merge.
	rec.Recorder.Record(ctx, audit.Event{Actor: &anon, Action: "saved_query.delete", Outcome: audit.OutcomeFailure,
		Target: audit.Target{ID: "sq9"}, Status: 404, Code: "not_found", Pattern: "DELETE /api/saved-queries/{id}"})
	rec.Flush()
	rows := rec.Rows()
	var signIn []catalog.AuditEvent
	for _, r := range rows {
		if r.Action == "auth.sign_in" {
			signIn = append(signIn, r)
		}
	}
	if len(signIn) != 2 || signIn[0].RepeatCount != 1 || signIn[1].RepeatCount != 4 {
		t.Fatalf("sign-in rows = %+v, want one row then a summary with repeat_count 4", signIn)
	}
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want 3", len(rows))
	}
	for _, q := range []string{"result:failed", "result:failure"} {
		if got := auditNames(t, rec.Catalog, q); len(got) != 3 {
			t.Errorf("%s matched %v", q, got)
		}
	}
}
