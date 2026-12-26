package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

const span416 = `"time_range":{"from":"2026-05-12T14:00:00Z","to":"2026-05-12T15:00:00Z"}`

var queryRoutes416 = []string{"/api/query", "/api/query/count", "/api/query/histogram"}

func errorMessage416(t *testing.T, rr *httptest.ResponseRecorder) string {
	t.Helper()
	var env errorEnvelope
	if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope: %v (body=%.300s)", err, rr.Body)
	}
	return env.Error.Message
}

// want416 checks a refusal: its status, code and a part of its message.
func want416(t *testing.T, name string, rr *httptest.ResponseRecorder, status int, code, text string) {
	t.Helper()
	if rr.Code != status {
		t.Errorf("%s: %d %.300s, want %d %s", name, rr.Code, rr.Body, status, code)
		return
	}
	if got := errorCode(t, rr); got != code {
		t.Errorf("%s: code %s, want %s", name, got, code)
	}
	msg := errorMessage416(t, rr)
	if !strings.Contains(msg, text) {
		t.Errorf("%s: message %.300q, want %q in it", name, msg, text)
	}
	if strings.Contains(msg, "SELECT") || strings.Contains(msg, "Binder") || strings.Contains(msg, "interface {}") {
		t.Errorf("%s: raw message %.300q", name, msg)
	}
}

// A value of the wrong type for its field is a 400 invalid_filter that
// names the field, on every route that takes a filter, and such a filter
// is not saved.
func TestFilterTypes416(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, map[string]any{"n": 5, "ok": true})})
	saved := newSavedQueryServer(t)
	for _, c := range []struct{ field, op, value, text string }{
		{"service", "gt", "5", `takes a quoted value such as "5", not a number`},
		{"level", "gte", "1.5", `such as "1.5", not a number`},
		{"message", "lt", "true", `such as "true", not a boolean`},
		{"host", "lte", "1", "not a number"},
		{"source", "gt", "false", "not a boolean"},
		{"raw", "gt", "7", "not a number"},
		{"attributes.ok", "gt", "true", "takes a number or text, not true"},
		{"attributes.n", "lte", "false", "takes a number or text, not false"},
		{"service", "eq", `{"a":1}`, "takes one value, not an object"},
		{"attributes.n", "contains", `["a"]`, "takes one value, not a list"},
		{"level", "in", `["info",{"a":1}]`, "value 2 of the in list is an object"},
		{"level", "not_in", `[["info"]]`, "value 1 of the not_in list is a list"},
		{"service", "eq", "null", `op "eq" requires value`},
		{"level", "in", `"info"`, "requires non-empty array value"},
		{"timestamp", "gt", "5", "timestamp"},
	} {
		leaf := fmt.Sprintf(`{"field":%q,"op":%q,"value":%s}`, c.field, c.op, c.value)
		nested := `{"op":"or","children":[{"field":"level","op":"eq","value":"info"},` + leaf + `]}`
		for _, body := range []string{`"filter":` + leaf, `"filter":` + nested, `"filters":[` + leaf + `]`} {
			for _, p := range queryRoutes416 {
				rr := doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`,`+body+`}`)
				want416(t, p+" "+body, rr, http.StatusBadRequest, "invalid_filter", c.text)
				if rr.Code == http.StatusBadRequest && !strings.Contains(errorMessage416(t, rr), c.field+": ") {
					t.Errorf("%s %s: field not named in %s", p, body, rr.Body)
				}
			}
			rr := doSavedQuery(t, saved, http.MethodPost, "/api/saved-queries", `{"name":"x","query":{`+body+`}}`)
			want416(t, "saved "+body, rr, http.StatusBadRequest, "invalid_filter", c.text)
		}
	}
	for q, field := range map[string]string{"service:>5": "service: ", "level:<=2": "level: "} {
		want416(t, "export "+q, exportGet(t, srv, url.Values{"format": {"csv"}, "q": {q}}), http.StatusBadRequest, "invalid_filter", field)
		for _, p := range queryRoutes416 {
			want416(t, p+" "+q, doSavedQuery(t, srv, http.MethodPost, p, fmt.Sprintf(`{%s,"q":%q}`, span416, q)), http.StatusBadRequest, "invalid_filter", field)
		}
		want416(t, "saved "+q, doSavedQuery(t, saved, http.MethodPost, "/api/saved-queries", fmt.Sprintf(`{"name":"x","query":{"q":%q}}`, q)),
			http.StatusBadRequest, "invalid_filter", field)
	}
}

// Comparisons across types that worked still do, with the same matches.
func TestFilterTypes416_LenientStillWorks(t *testing.T) {
	five := exportEventAt(0, map[string]any{"n": 5, "ok": true, "s": "5"})
	five.Service = "5"
	other := exportEventAt(1, map[string]any{"n": 7, "ok": false, "s": "x"})
	other.Service = "true"
	srv := newExportServer(t, []ingest.Event{five, other})
	for leaf, want := range map[string]int64{
		`"field":"service","op":"eq","value":5`:                     1,
		`"field":"service","op":"eq","value":true`:                  1,
		`"field":"service","op":"neq","value":5`:                    1,
		`"field":"service","op":"in","value":[5,true,null]`:         2,
		`"field":"service","op":"not_in","value":[5]`:               1,
		`"field":"service","op":"contains","value":5`:               1,
		`"field":"service","op":"gt","value":"5"`:                   1,
		`"field":"service","op":"gte","value":"5"`:                  2,
		`"field":"attributes.n","op":"eq","value":"5"`:              1,
		`"field":"attributes.n","op":"gt","value":5`:                1,
		`"field":"attributes.n","op":"gt","value":"5"`:              1,
		`"field":"attributes.s","op":"eq","value":5`:                1,
		`"field":"attributes.s","op":"gte","value":5`:               1,
		`"field":"attributes.ok","op":"eq","value":true`:            1,
		`"field":"attributes.ok","op":"in","value":["true",false]`:  2,
		`"field":"attributes.ok","op":"starts_with","value":"true"`: 1,
	} {
		rr := doSavedQuery(t, srv, http.MethodPost, "/api/query/count", `{`+span416+`,"filter":{`+leaf+`}}`)
		var got struct {
			Count int64 `json:"count"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil || rr.Code != http.StatusOK || got.Count != want {
			t.Errorf("%s: %d %s, want %d", leaf, rr.Code, rr.Body, want)
		}
	}
}

func list416(n int) string {
	return `{"field":"service","op":"in","value":[` + strings.TrimSuffix(strings.Repeat(`"a",`, n), ",") + `]}`
}

// The conditions of a filter and its search, and the values of its lists,
// are limited at exactly MaxConditions and MaxListValues on every route.
func TestFilterSize416(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, nil)})
	saved := newSavedQueryServer(t)
	const m, v = query.MaxConditions, query.MaxListValues
	const conditions, values = "has 1001 conditions, and at most 1000 are allowed", "lists have 5001 values, and at most 5000 are allowed"
	leaf := `{"field":"host","op":"eq","value":"a"}`
	tree := func(leaf string, n int) string {
		return `{"op":"or","children":[` + strings.TrimSuffix(strings.Repeat(leaf+",", n), ",") + `]}`
	}
	levels := func(n int) string { return strings.ReplaceAll(list416(n), `"service"`, `"level"`) }
	for name, c := range map[string][3]string{
		"list":          {`"filter":` + list416(v), `"filter":` + list416(v+1), values},
		"levels":        {`"filter":` + levels(v), `"filter":` + levels(v+1), values},
		"lists":         {`"filters":[` + list416(v-1) + `,` + levels(1) + `]`, `"filters":[` + list416(v) + `,` + levels(1) + `]`, values},
		"or":            {`"filter":` + tree(leaf, m-1), `"filter":` + tree(leaf, m), conditions},
		"tree + search": {`"search":"b","filter":` + tree(leaf, m-2), `"search":"b","filter":` + tree(leaf, m-1), conditions},
		"search leaf":   {`"filter":` + tree(`{"op":"search","value":"a b"}`, 499), `"filter":` + tree(`{"op":"search","value":"a b"}`, 500), conditions},
		"search":        {`"search":"` + strings.Repeat("a ", m) + `"`, `"search":"` + strings.Repeat("a ", m+1) + `"`, conditions},
		"q":             {`"q":"` + strings.Repeat("a ", m) + `"`, `"q":"` + strings.Repeat("a ", m+1) + `"`, conditions},
	} {
		for _, p := range queryRoutes416 {
			if rr := doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`,`+c[0]+`}`); rr.Code != http.StatusOK {
				t.Errorf("%s %s at the limit: %d %.300s", p, name, rr.Code, rr.Body)
			}
			want416(t, p+" "+name, doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`,`+c[1]+`}`), http.StatusBadRequest, "filter_too_large", c[2])
		}
		body := func(q string) string {
			return `{"name":"` + name + `","query":{"time_range":{"from":"now-1h","to":"now"},` + q + `}}`
		}
		if rr := doSavedQuery(t, saved, http.MethodPost, "/api/saved-queries", body(c[0])); rr.Code != http.StatusCreated {
			t.Errorf("saved %s at the limit: %d %.300s", name, rr.Code, rr.Body)
		}
		want416(t, "saved "+name, doSavedQuery(t, saved, http.MethodPost, "/api/saved-queries", body(c[1])), http.StatusBadRequest, "filter_too_large", c[2])
	}
	if rr := exportGet(t, srv, url.Values{"format": {"ndjson"}, "q": {strings.Repeat("a ", m)}}); rr.Code != http.StatusOK {
		t.Errorf("export at the limit: %d %.300s", rr.Code, rr.Body)
	}
	want416(t, "export", exportGet(t, srv, url.Values{"format": {"ndjson"}, "q": {strings.Repeat("a ", m+1)}}), http.StatusBadRequest, "filter_too_large", conditions)
}

// The patterns of all free-text words together are limited, wherever the
// words are; a term's own limits stay.
func TestSearchPatterns416(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, nil)})
	saved := newSavedQueryServer(t)
	// 1,024 digits are 1,024 bytes of pattern, and 256 of them the limit.
	word := func(i int) string { return fmt.Sprintf("%01024d", i) }
	words := func(n int) string {
		w := make([]string, n)
		for i := range w {
			w[i] = word(i)
		}
		return strings.Join(w, " ")
	}
	leaves := func(value string, n int) string {
		return `{"op":"or","children":[` + strings.TrimSuffix(strings.Repeat(`{"op":"search","value":"`+value+`"},`, n), ",") + `]}`
	}
	const text = "at most 262144 are allowed; use fewer or shorter words"
	wild := strings.Repeat("e", 17) + strings.Repeat("?s", 170)
	for name, c := range map[string][2]string{
		"search":        {`"search":"` + words(256) + `"`, `"search":"` + words(256) + ` 1"`},
		"q":             {`"q":"` + words(256) + `"`, `"q":"` + words(256) + ` 1"`},
		"leaves":        {`"filter":` + leaves(word(1), 256), `"filter":` + leaves(word(1), 257)},
		"search + leaf": {`"search":"` + words(128) + `","filter":` + leaves(word(1), 128), `"search":"` + words(128) + `","filter":` + leaves(word(1), 129)},
		"wildcards":     {`"filter":` + leaves(wild, 40), `"filter":` + leaves(wild, 999)},
		// A phrase over 1,024 characters builds no pattern.
		"long phrase": {`"search":"` + strings.Repeat("a", 300000) + `"`, `"search":"` + strings.Repeat("a", 300000) + " " + words(257) + `"`},
	} {
		for _, p := range queryRoutes416 {
			if rr := doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`,`+c[0]+`}`); rr.Code != http.StatusOK {
				t.Errorf("%s %s at the limit: %d %.300s", p, name, rr.Code, rr.Body)
			}
			want416(t, p+" "+name, doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`,`+c[1]+`}`), http.StatusBadRequest, "filter_too_large", text)
		}
	}
	// A saved query is 64KiB at most, and reaches the limit with wildcards.
	want416(t, "saved", doSavedQuery(t, saved, http.MethodPost, "/api/saved-queries", `{"name":"x","query":{"filter":`+leaves(wild, 80)+`}}`),
		http.StatusBadRequest, "filter_too_large", text)
	want416(t, "export", exportGet(t, srv, url.Values{"format": {"ndjson"}, "q": {words(257)}}), http.StatusBadRequest, "filter_too_large", text)
}

// JSON of the wrong shape is refused in plain words.
func TestFilterShape416(t *testing.T) {
	srv := newExportServer(t, nil)
	for filter, text := range map[string]string{
		`"abc"`:                           "a filter node must be an object",
		`5`:                               "a filter node must be an object",
		`["a"]`:                           "a filter node must be an object",
		`null`:                            `a filter node must have "children" or "field"`,
		`{"a":1}`:                         `a filter node must have "children" or "field"`,
		`{"op":5}`:                        `a filter node's "op" must be text`,
		`{"field":5,"op":"eq","value":1}`: `a filter node's "field" must be text`,
		`{"field":"host","op":"eq","value":"a","case_sensitive":"x"}`: `a filter node's "case_sensitive" must be true or false`,
		`{"op":"and","children":5}`:                                   `a filter node's "children" must be a list of filter nodes`,
		`{"op":"and","children":[],"not":"x"}`:                        `a filter node's "not" must be true or false`,
		`{"op":"and","children":["abc"]}`:                             "children[0]: a filter node must be an object",
	} {
		for _, p := range queryRoutes416 {
			for form, prefix := range map[string]string{`"filter":` + filter: "", `"filters":[` + filter + `]`: "filters[0]: "} {
				if form == `"filter":null` {
					continue // no filter
				}
				rr := doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`,`+form+`}`)
				want416(t, p+" "+form, rr, http.StatusBadRequest, "invalid_filter", prefix+text)
				if b := rr.Body.String(); strings.Contains(b, "Go ") || strings.Contains(b, "struct") {
					t.Errorf("%s %s: Go types in %s", p, form, b)
				}
			}
		}
	}
	for body, text := range map[string]string{`"abc"`: "the request body has the wrong JSON type", `{"filters":"abc"}`: `"filters" has the wrong JSON type`} {
		want416(t, body, doSavedQuery(t, srv, http.MethodPost, "/api/query", body), http.StatusBadRequest, "bad_request", text)
	}
}

// A tree that is too deep says so on every route and form.
func TestFilterDepth416(t *testing.T) {
	srv := newExportServer(t, nil)
	saved := newSavedQueryServer(t)
	deep := func(n int) string {
		return strings.Repeat(`{"op":"and","children":[`, n) + `{"field":"host","op":"eq","value":"a"}` + strings.Repeat(`]}`, n)
	}
	for _, body := range []string{`"filter":` + deep(query.MaxFilterDepth+1), `"filter":` + deep(4000), `"filters":[` + deep(query.MaxFilterDepth+1) + `]`} {
		for _, p := range queryRoutes416 {
			want416(t, p, doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`,`+body+`}`), http.StatusBadRequest, "filter_too_deep", "")
		}
	}
	want416(t, "saved", doSavedQuery(t, saved, http.MethodPost, "/api/saved-queries", `{"name":"x","query":{"filter":`+deep(query.MaxFilterDepth+1)+`}}`),
		http.StatusBadRequest, "filter_too_deep", "")
	for n, status := range map[int]int{256: http.StatusOK, 257: http.StatusBadRequest, 500000: http.StatusBadRequest} {
		q := strings.Repeat("(", n) + "a" + strings.Repeat(")", n)
		rr := doSavedQuery(t, srv, http.MethodPost, "/api/parse-query", `{"q":"`+q+`"}`)
		if rr.Code != status {
			t.Errorf("%d parentheses: %d %.300s", n, rr.Code, rr.Body)
		}
	}
}

// Every query route takes a body of query.MaxBody bytes and answers 413
// to one more, whether or not the length is declared.
func TestQueryBody416(t *testing.T) {
	srv := newExportServer(t, nil)
	for _, p := range append([]string{"/api/parse-query", "/api/search-suggest"}, queryRoutes416...) {
		body := func(n int) string {
			const pre, post = `{` + span416 + `,"q":"a","pad":"`, `"}`
			return pre + strings.Repeat("x", n-len(pre)-len(post)) + post
		}
		if rr := doSavedQuery(t, srv, http.MethodPost, p, body(query.MaxBody)); rr.Code != http.StatusOK {
			t.Errorf("%s at the limit: %d %.300s", p, rr.Code, rr.Body)
		}
		want416(t, p, doSavedQuery(t, srv, http.MethodPost, p, body(query.MaxBody+1)),
			http.StatusRequestEntityTooLarge, "payload_too_large", "has 1048577 bytes, and at most 1048576 are allowed")
		r := httptest.NewRequest(http.MethodPost, p, strings.NewReader(body(query.MaxBody+1)))
		r.ContentLength = -1
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, r)
		want416(t, p+" chunked", rr, http.StatusRequestEntityTooLarge, "payload_too_large", "larger than the 1048576 bytes")
	}
}

func TestSortKeys416(t *testing.T) {
	srv := newExportServer(t, []ingest.Event{exportEventAt(0, nil)})
	key := `{"field":"timestamp","order":"desc"},`
	body := func(n int) string {
		return `{` + span416 + `,"sort":[` + strings.TrimSuffix(strings.Repeat(key, n), ",") + `]}`
	}
	n := len(query.SortableFields)
	if rr := doSavedQuery(t, srv, http.MethodPost, "/api/query", body(n)); rr.Code != http.StatusOK {
		t.Errorf("%d keys: %d %s", n, rr.Code, rr.Body)
	}
	want416(t, "sort", doSavedQuery(t, srv, http.MethodPost, "/api/query", body(n+1)),
		http.StatusBadRequest, "bad_request", fmt.Sprintf("%d sort keys, and at most %d", n+1, n))
}

// A facet named many times is computed once.
func TestFacetList416(t *testing.T) {
	srv := newFacetServer(t)
	specs, unknown := srv.resolveFacetSpecs([]string{"level", "service", "level", "nope", "nope", "level"})
	if len(specs) != 2 || len(unknown) != 1 {
		t.Errorf("specs %v, unknown %v, want level and service once", specs, unknown)
	}
}

// failingSource fails each read as DuckDB does, with SQL and a path.
type failingSource struct{ err error }

func (f failingSource) QueryActive(context.Context, string, string, ...any) (*sql.Rows, bool, error) {
	return nil, true, f.err
}

// An unexpected database error is in the log in full and not in the
// answer; an expected one keeps its code.
func TestInternalError416(t *testing.T) {
	const secret = `Binder Error: SELECT boom FROM read_parquet('/data/segments/202605121400.parquet')`
	var fail failingSource
	srv, mgr, _ := newExportFixtureWith(t, func(*segments.Manager) query.ActiveSegmentSource { return &fail })
	if err := mgr.Flush(context.Background(), []ingest.Event{exportEventAt(0, nil)}); err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	srv.logger = slog.New(slog.NewTextHandler(&log, nil))
	run := func() map[string]*httptest.ResponseRecorder {
		out := map[string]*httptest.ResponseRecorder{
			"csv":    exportGet(t, srv, url.Values{"format": {"csv"}}),
			"ndjson": exportGet(t, srv, url.Values{"format": {"ndjson"}}),
		}
		for _, p := range queryRoutes416 {
			out[p] = doSavedQuery(t, srv, http.MethodPost, p, `{`+span416+`}`)
		}
		return out
	}
	fail.err = errors.New(secret)
	for p, rr := range run() {
		want416(t, p, rr, http.StatusInternalServerError, "internal_error", "the server log has the details")
		if b := rr.Body.String(); strings.Contains(b, "boom") || strings.Contains(b, "/data") || strings.Contains(b, "202605121400") {
			t.Errorf("%s: raw error %s", p, b)
		}
	}
	if n := strings.Count(log.String(), "SELECT boom"); n != 5 {
		t.Errorf("logged the error %d times, want 5:\n%s", n, log.String())
	}
	fail.err = fmt.Errorf("segment 202605121400: %w", context.DeadlineExceeded)
	for p, rr := range run() {
		want416(t, p, rr, http.StatusInternalServerError, "internal_error", "ran out of time")
	}
	fail.err = fmt.Errorf("segment 202605121400: %w", segments.ErrSegmentReopening)
	for p, rr := range run() {
		want416(t, p, rr, http.StatusServiceUnavailable, "segment_reopening", "try again")
	}
}

// A catalog that can't be read gives the general message on the routes
// that only read or write the catalog.
func TestCatalogError416(t *testing.T) {
	srv, cat, _ := newArchiveServer(t)
	var log bytes.Buffer
	srv.logger = slog.New(slog.NewTextHandler(&log, nil))
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	for _, r := range [][3]string{
		{http.MethodGet, "/api/saved-queries"},
		{http.MethodPost, "/api/saved-queries", `{"name":"a","query":{"time_range":{"from":"now-1h","to":"now"},"q":"a"}}`},
		{http.MethodDelete, "/api/saved-queries/sq-1"},
		{http.MethodGet, "/api/facet-sets"},
		{http.MethodGet, "/api/segments"},
		{http.MethodGet, "/api/alerts"},
		{http.MethodGet, "/api/jobs/arc-1"},
		{http.MethodPost, "/api/archive", `{"segment_id":"202605121400"}`},
		{http.MethodPost, "/api/archive", `{"older_than":"1d"}`},
		{http.MethodPost, "/api/rehydrate", `{"segment_id":"202605121400"}`},
		{http.MethodPost, "/api/rehydrate", `{` + span416 + `}`},
	} {
		log.Reset()
		rr := doSavedQuery(t, srv, r[0], r[1], r[2])
		want416(t, r[0]+" "+r[1], rr, http.StatusInternalServerError, "internal_error", internalErrorMessage)
		if !strings.Contains(log.String(), "database is closed") || strings.Contains(rr.Body.String(), "database is closed") {
			t.Errorf("%s %s: body %s, log %s", r[0], r[1], rr.Body, log.String())
		}
	}
}

// A range past the years JSON times can hold still gets a full answer.
func TestFarYears416(t *testing.T) {
	srv := newExportServer(t, nil)
	for _, c := range [][2]string{
		{"9999-12-31T22:00:00Z", "9999-12-31T23:59:00-02:00"},
		{"9999-12-31T23:00:00-02:00", "9999-12-31T23:59:00-02:00"},
		{"0000-01-01T00:00:00+02:00", "0000-01-01T01:00:00Z"},
		{"0000-01-01T00:00:00+02:00", "0000-01-01T01:00:00+02:00"},
	} {
		body := `{"time_range":{"from":"` + c[0] + `","to":"` + c[1] + `"}}`
		for _, p := range queryRoutes416 {
			rr := doSavedQuery(t, srv, http.MethodPost, p, body)
			if rr.Code != http.StatusOK || !json.Valid(rr.Body.Bytes()) {
				t.Errorf("%s %v: %d %q", p, c, rr.Code, rr.Body)
			}
			if p != "/api/query/histogram" {
				continue
			}
			var got struct {
				TimeRange timeRange `json:"time_range"`
				Buckets   []struct {
					Start, End time.Time
				} `json:"buckets"`
			}
			if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil || len(got.Buckets) == 0 {
				t.Errorf("%v: %v, %d buckets", c, err, len(got.Buckets))
				continue
			}
			from, _ := time.Parse(time.RFC3339, c[0])
			to, _ := time.Parse(time.RFC3339, c[1])
			if !got.TimeRange.From.Equal(from) || !got.TimeRange.To.Equal(to) || !got.Buckets[len(got.Buckets)-1].End.Equal(to) {
				t.Errorf("%v: answered %v, last bucket %v", c, got.TimeRange, got.Buckets[len(got.Buckets)-1])
			}
		}
		for _, format := range []string{"ndjson", "csv"} {
			if rr := exportGet(t, srv, url.Values{"format": {format}, "from": {c[0]}, "to": {c[1]}}); rr.Code != http.StatusOK {
				t.Errorf("export %v: %d %s", c, rr.Code, rr.Body)
			}
		}
	}
}
