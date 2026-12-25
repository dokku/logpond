package api

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A timestamp leaf that DuckDB can't run is a 400 invalid_filter on every
// query endpoint, without the SQL; the forms DuckDB reads keep working
// (#406).
func TestTimestampFilter_BadValues(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, nil)})
	q := func(v any) string { b, _ := json.Marshal(v); return string(b) }
	leaf := func(op, value, extra string) string {
		return fmt.Sprintf(`{"field":"timestamp","op":%q,"value":%s%s}`, op, value, extra)
	}
	const cs = `,"case_sensitive":true`
	run := func(filter string) map[string]*httptest.ResponseRecorder {
		out := map[string]*httptest.ResponseRecorder{}
		const span = `"from":"2026-05-12T14:00:00Z","to":"2026-05-12T15:00:00Z"`
		for _, p := range []string{"/api/query", "/api/query/count", "/api/query/histogram"} {
			out[p] = doSavedQuery(t, srv, http.MethodPost, p, `{"time_range":{`+span+`},`+span+`,"filter":`+filter+`}`)
		}
		return out
	}

	var bad []string
	for _, v := range []string{q("2026-05-12T14:00:00Z\x00"), q("\x00"), q("junk"), q(""), "5", "1.5", "true", q("2026-02-30"), q(strings.Repeat("é", 500))} {
		bad = append(bad, leaf("gt", v, ""), leaf("eq", v, cs), leaf("neq", v, cs), leaf("in", "["+q("2026-05-12")+","+v+"]", cs),
			`{"op":"and","children":[`+leaf("gte", q("2026-05-12"), "")+`,`+leaf("lte", v, "")+`]}`,
			`{"op":"or","children":[{"field":"level","op":"eq","value":"info"},`+leaf("lt", v, "")+`]}`)
	}
	good := q("2026-05-12T14:00:00Z")
	bad = append(bad, leaf("eq", good, ""), leaf("in", "["+good+"]", ""), leaf("contains", good, ""), leaf("starts_with", good, ""))
	for _, f := range bad {
		for p, rr := range run(f) {
			body := rr.Body.String()
			if rr.Code != http.StatusBadRequest || errorCode(t, rr) != "invalid_filter" {
				t.Errorf("%s %s: %d %s", p, f, rr.Code, body)
			}
			if strings.Contains(body, "SELECT") || strings.Contains(body, "CAST") || !strings.Contains(body, "timestamp: ") || len(body) > 600 {
				t.Errorf("%s %s: error %s", p, f, body)
			}
		}
	}

	for _, v := range []string{"2026-05-12T14:00:00Z", "2026-05-12T14:00:00.123456789+05:30", "2026-05-12", "2026-05-12 14:00",
		"2026-05-12 14:00:00", "2026/05/12", "2026-5-2", "2026-05-12T14:00:00 UTC", "2026-05-12 14:00:00 America/New_York",
		"epoch", "infinity", "-infinity", "44-03-15 (BC)"} {
		for _, f := range []string{leaf("gt", q(v), ""), leaf("eq", q(v), cs), leaf("not_in", "["+q(v)+"]", cs)} {
			for p, rr := range run(f) {
				if rr.Code != http.StatusOK {
					t.Errorf("%s %s: %d %s", p, f, rr.Code, rr.Body)
				}
			}
		}
	}
	// The export takes the search bar's syntax only.
	for text, want := range map[string]int{"timestamp:>junk": 400, "timestamp:>\"2026-05-12\x00\"": 400, "timestamp:[2026-05-12 TO junk]": 400,
		"timestamp:>5": 400, "timestamp:2026*": 400, "timestamp:>2026-05-12": 200} {
		rr := exportGet(t, srv, url.Values{"format": {"ndjson"}, "q": {text}})
		if rr.Code != want || (want == 400 && errorCode(t, rr) != "invalid_filter") {
			t.Errorf("export %q: %d %s, want %d", text, rr.Code, rr.Body, want)
		}
	}
	for p, rr := range run(`{"field":"timestamp","op":"exists"}`) {
		if rr.Code != http.StatusOK {
			t.Errorf("%s exists: %d %s", p, rr.Code, rr.Body)
		}
	}
}

// A check that can't finish is a 503 with Retry-After and no SQL on every
// query endpoint (#406).
func TestTimestampFilter_CheckBusy(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, nil)})
	defer query.SetLevelEvalOpenForTest(func(context.Context) (*duckdb.Connection, error) { return nil, errors.New("SELECT boom") })()
	const body = `{"time_range":{"from":"2026-05-12T14:00:00Z","to":"2026-05-12T15:00:00Z"},"filter":{"field":"timestamp","op":"gt","value":"2026-05-12"}}`
	got := map[string]*httptest.ResponseRecorder{"export": exportGet(t, srv, url.Values{"format": {"ndjson"}, "q": {"timestamp:>2026-05-12"}})}
	for _, p := range []string{"/api/query", "/api/query/count", "/api/query/histogram"} {
		got[p] = doSavedQuery(t, srv, http.MethodPost, p, body)
	}
	for p, rr := range got {
		if rr.Code != http.StatusServiceUnavailable || errorCode(t, rr) != "timestamp_check_busy" || rr.Header().Get("Retry-After") != "1" ||
			strings.Contains(rr.Body.String(), "SELECT") {
			t.Errorf("%s: %d, Retry-After %q, %s", p, rr.Code, rr.Header().Get("Retry-After"), rr.Body)
		}
	}
}

// A saved query with a filter that can't run is still stored and listed.
func TestSavedQueries_BadTimestampFilterLoads(t *testing.T) {
	srv := newSavedQueryServer(t)
	for i, v := range []string{`"junk"`, `"2026-05-12\u0000"`} {
		rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", fmt.Sprintf(
			`{"name":"bad %d","query":{"time_range":{"from":"now-1h","to":"now"},"filter":{"field":"timestamp","op":"gt","value":%s}}}`, i, v))
		if rr.Code != http.StatusCreated {
			t.Fatalf("create %s: %d %s", v, rr.Code, rr.Body)
		}
	}
	if l := listSavedQueries(t, srv); len(l.SavedQueries) != 2 {
		t.Errorf("listed %d saved queries, want 2", len(l.SavedQueries))
	}
}

// The username typed at a failed sign-in reaches the audit export as
// text, never as a formula, also behind a NUL (#406).
func TestAuditExport_FailedSignInFormula(t *testing.T) {
	e := auth157NewServer(t, nil)
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	name := "\x00=HYPERLINK(\"http://x\")"
	r := httptest.NewRequest(http.MethodPost, "/login", nil).WithContext(context.Background())
	if _, err := e.svc.SignIn(httptest.NewRecorder(), r, name, "wrong"); err == nil {
		t.Fatal("sign-in worked")
	}
	e.rec.Flush()
	st, body, _ := e.do(auth157Req{method: "GET", path: "/api/admin/audit/export", cookie: admin})
	if st != http.StatusOK {
		t.Fatalf("export: %d %s", st, body)
	}
	recs, err := csv.NewReader(strings.NewReader(body)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, rec := range recs {
		for _, c := range rec {
			if c == name {
				t.Errorf("unguarded cell %q", c)
			}
			found = found || c == "'"+name
		}
	}
	if !found {
		t.Errorf("no guarded username in %q", body)
	}
}
