package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/alerts"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
)

func newAlertServer(t *testing.T, withEvaluator bool) *Server {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	buf := ingest.NewBuffer(1 << 20)
	m := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	var eval *alerts.Evaluator
	if withEvaluator {
		eval = alerts.New(alerts.Options{Catalog: cat, Interval: 90 * time.Second, MaxTimeRange: 24 * time.Hour,
			WebhookTimeout: time.Second, Registerer: m.Registry})
	}
	return New(Options{
		Buffer:       buf,
		Metrics:      m,
		Extractors:   map[string]*ingest.Extractor{},
		Catalog:      cat,
		MaxTimeRange: 24 * time.Hour,
		Alerts:       eval,
	})
}

func createSavedQuery(t *testing.T, srv *Server, name, extra string) string {
	t.Helper()
	body := `{"name":"` + name + `","query":{"time_range":{"from":"now-1h","to":"now"},"q":"level:error"}` + extra + `}`
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries", body)
	if rr.Code != http.StatusCreated {
		t.Fatalf("create status %d body=%s", rr.Code, rr.Body)
	}
	var out struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &out)
	return out.ID
}

func errorField(t *testing.T, rr *httptest.ResponseRecorder) string {
	t.Helper()
	var env errorEnvelope
	_ = json.Unmarshal(rr.Body.Bytes(), &env)
	f, _ := env.Error.Details["field"].(string)
	return f
}

const validAlert = `{"comparator":"above","threshold":50,"window":"5m","delivery":"webhook","target":"https://hooks.example.com/abc"}`

func TestAlertAPI_PutGetListDelete(t *testing.T) {
	srv := newAlertServer(t, true)
	id := createSavedQuery(t, srv, "worker errors", "")

	if rr := doSavedQuery(t, srv, http.MethodGet, "/api/saved-queries/"+id+"/alert", ""); rr.Code != http.StatusNotFound {
		t.Fatalf("GET before PUT: %d", rr.Code)
	}
	if rr := doSavedQuery(t, srv, http.MethodPut, "/api/saved-queries/sq-nope/alert", validAlert); rr.Code != http.StatusNotFound {
		t.Fatalf("PUT unknown query: %d %s", rr.Code, rr.Body)
	}
	rr := doSavedQuery(t, srv, http.MethodPut, "/api/saved-queries/"+id+"/alert", validAlert)
	if rr.Code != http.StatusOK {
		t.Fatalf("PUT: %d %s", rr.Code, rr.Body)
	}
	var got alertDTO
	_ = json.Unmarshal(rr.Body.Bytes(), &got)
	if got.SavedQueryID != id || !got.Enabled || got.State != "ok" || got.Threshold != 50 || got.Q != "level:error" ||
		got.Name != "worker errors" || got.LastCheckedAt != nil || got.LastCount != nil {
		t.Fatalf("PUT body = %+v", got)
	}

	rr = doSavedQuery(t, srv, http.MethodGet, "/api/alerts", "")
	var list struct {
		Alerts        []alertDTO `json:"alerts"`
		CheckInterval string     `json:"check_interval"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &list)
	if rr.Code != http.StatusOK || len(list.Alerts) != 1 || list.CheckInterval != "1m30s" {
		t.Fatalf("list: %d %s", rr.Code, rr.Body)
	}

	if rr := doSavedQuery(t, srv, http.MethodDelete, "/api/saved-queries/"+id+"/alert", ""); rr.Code != http.StatusNoContent {
		t.Fatalf("DELETE: %d", rr.Code)
	}
	if rr := doSavedQuery(t, srv, http.MethodDelete, "/api/saved-queries/"+id+"/alert", ""); rr.Code != http.StatusNotFound {
		t.Fatalf("second DELETE: %d", rr.Code)
	}
}

func TestAlertAPI_Validation(t *testing.T) {
	srv := newAlertServer(t, true)
	id := createSavedQuery(t, srv, "q", "")
	for body, field := range map[string]string{
		`{"comparator":"above","window":"5m","delivery":"webhook","target":"https://h.example.com"}`:                     "threshold",
		`{"comparator":"equals","threshold":1,"window":"5m","delivery":"webhook","target":"https://h.example.com"}`:      "comparator",
		`{"comparator":"above","threshold":1,"window":"48h","delivery":"webhook","target":"https://h.example.com"}`:      "window",
		`{"comparator":"above","threshold":1,"window":"5m","delivery":"pager","target":"https://h.example.com"}`:         "delivery",
		`{"comparator":"above","threshold":1,"window":"5m","delivery":"webhook","target":"javascript:alert(1)"}`:         "target",
		`{"comparator":"above","threshold":1,"window":"5m","delivery":"script","target":"/definitely/not/here.sh"}`:      "target",
		`{"comparator":"above","threshold":1,"window":"5m","delivery":"webhook","target":"https://h.example.com","x":1}`: "alert",
	} {
		rr := doSavedQuery(t, srv, http.MethodPut, "/api/saved-queries/"+id+"/alert", body)
		if rr.Code != http.StatusBadRequest || errorCode(t, rr) != "bad_request" || errorField(t, rr) != field {
			t.Errorf("%s: %d %s, want 400 on %s", body, rr.Code, rr.Body, field)
		}
	}
}

func TestAlertAPI_CreateSavedQueryWithAlert(t *testing.T) {
	srv := newAlertServer(t, true)
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries",
		`{"name":"bad","query":{"time_range":{"from":"now-1h","to":"now"},"q":"x"},"alert":{"comparator":"above","threshold":1,"window":"5m","delivery":"webhook","target":"ftp://x"}}`)
	if rr.Code != http.StatusBadRequest || errorField(t, rr) != "alert.target" {
		t.Fatalf("invalid alert: %d %s", rr.Code, rr.Body)
	}
	if n := len(listSavedQueries(t, srv).SavedQueries); n != 0 {
		t.Fatalf("invalid alert still saved the query (%d rows)", n)
	}

	rr = doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries",
		`{"name":"good","query":{"time_range":{"from":"now-1h","to":"now"},"q":"x"},"alert":`+validAlert+`}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("create with alert: %d %s", rr.Code, rr.Body)
	}
	var out savedQueryDTO
	_ = json.Unmarshal(rr.Body.Bytes(), &out)
	if out.Alert == nil || out.Alert.SavedQueryID != out.ID || out.Alert.Window != "5m" {
		t.Fatalf("create response = %s", rr.Body)
	}

	// Deleting the saved query deletes its alert.
	if rr := doSavedQuery(t, srv, http.MethodDelete, "/api/saved-queries/"+out.ID, ""); rr.Code != http.StatusNoContent {
		t.Fatal(rr.Code)
	}
	if rr := doSavedQuery(t, srv, http.MethodGet, "/api/saved-queries/"+out.ID+"/alert", ""); rr.Code != http.StatusNotFound {
		t.Fatalf("alert survived its query: %d", rr.Code)
	}
}

func TestAlertAPI_SendTest(t *testing.T) {
	var hits atomic.Int32
	var lastBody atomic.Value
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		b, _ := io.ReadAll(r.Body)
		lastBody.Store(string(b))
		if strings.HasSuffix(r.URL.Path, "/fail") {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer hook.Close()

	if rr := doSavedQuery(t, newAlertServer(t, false), http.MethodPost, "/api/alerts/test", ""); rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("no evaluator: %d", rr.Code)
	}

	srv := newAlertServer(t, true)
	// An unsaved alert from the save dialog.
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/alerts/test",
		`{"name":"draft","q":"service:api","alert":{"comparator":"above","threshold":3,"window":"5m","delivery":"webhook","target":"`+hook.URL+`/ok"}}`)
	var res struct {
		Results []alertTestResult `json:"results"`
		Sent    int               `json:"sent"`
		Failed  int               `json:"failed"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &res)
	if rr.Code != http.StatusOK || res.Sent != 1 || !res.Results[0].OK || res.Results[0].Name != "draft" {
		t.Fatalf("ad hoc test: %d %s", rr.Code, rr.Body)
	}
	if body, _ := lastBody.Load().(string); !strings.Contains(body, `"event":"test"`) || !strings.Contains(body, `"q":"service:api"`) {
		t.Fatalf("test payload = %s", body)
	}

	// Stored alerts: one ok, one failing, one disabled (skipped by "all").
	a := createSavedQuery(t, srv, "a", `,"alert":{"comparator":"above","threshold":1,"window":"5m","delivery":"webhook","target":"`+hook.URL+`/ok"}`)
	createSavedQuery(t, srv, "b", `,"alert":{"comparator":"above","threshold":1,"window":"5m","delivery":"webhook","target":"`+hook.URL+`/fail"}`)
	createSavedQuery(t, srv, "c", `,"alert":{"enabled":false,"comparator":"above","threshold":1,"window":"5m","delivery":"webhook","target":"`+hook.URL+`/ok"}`)

	rr = doSavedQuery(t, srv, http.MethodPost, "/api/alerts/test", `{"saved_query_id":"`+a+`"}`)
	_ = json.Unmarshal(rr.Body.Bytes(), &res)
	if rr.Code != http.StatusOK || res.Sent != 1 || res.Results[0].SavedQueryID != a {
		t.Fatalf("stored test: %s", rr.Body)
	}
	before := hits.Load()
	rr = doSavedQuery(t, srv, http.MethodPost, "/api/alerts/test", "")
	_ = json.Unmarshal(rr.Body.Bytes(), &res)
	if res.Sent != 1 || res.Failed != 1 || len(res.Results) != 2 || hits.Load()-before != 2 {
		t.Fatalf("test all: %s (hits %d)", rr.Body, hits.Load()-before)
	}
	for _, r := range res.Results {
		if r.Name == "b" && (r.OK || r.Error == nil || *r.Error != "webhook returned HTTP 500") {
			t.Fatalf("failing result = %+v", r)
		}
	}
	if rr := doSavedQuery(t, srv, http.MethodPost, "/api/alerts/test", `{"saved_query_id":"sq-none"}`); rr.Code != http.StatusNotFound {
		t.Fatalf("unknown id: %d", rr.Code)
	}
}

func TestAlertAPI_MetricsRegistered(t *testing.T) {
	srv := newAlertServer(t, true)
	rr := doSavedQuery(t, srv, http.MethodGet, "/metrics", "")
	// Counter vecs appear once they have a sample; the histogram always does.
	if !strings.Contains(rr.Body.String(), "logpond_alert_check_duration_seconds") {
		t.Fatalf("metrics missing alert histogram")
	}
}
