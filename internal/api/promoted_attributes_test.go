package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

type promote154Call struct {
	action, field string
	details       map[string]any
	done          bool
	before, after map[string]any
}

// promote154Recorder replaces the audit hook and records its calls.
type promote154Recorder struct{ calls []*promote154Call }

func (rec *promote154Recorder) hook(_ *http.Request, action, field string, details map[string]any) func(before, after map[string]any) {
	c := &promote154Call{action: action, field: field, details: details}
	rec.calls = append(rec.calls, c)
	return func(before, after map[string]any) {
		c.done = true
		c.before, c.after = before, after
	}
}

func promote154NewServer(t *testing.T, config []promote.Field) (*Server, *promote.Registry, *promote.Set, *promote154Recorder) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	set := promote.NewSet(nil)
	reg := promote.NewRegistry(cat, set, nil)
	if err := reg.Load(context.Background(), config); err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer:     buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{},
		Promoted:   set,
		Promotions: reg,
	})
	rec := &promote154Recorder{}
	srv.auditPromotion = rec.hook
	return srv, reg, set, rec
}

func promote154Do(t *testing.T, srv *Server, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

type promote154ErrBody struct {
	Error struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	} `json:"error"`
}

func promote154Err(t *testing.T, rr *httptest.ResponseRecorder, status int, code string) promote154ErrBody {
	t.Helper()
	if rr.Code != status {
		t.Fatalf("status %d, want %d; body=%s", rr.Code, status, rr.Body)
	}
	var b promote154ErrBody
	if err := json.Unmarshal(rr.Body.Bytes(), &b); err != nil {
		t.Fatal(err)
	}
	if b.Error.Code != code {
		t.Fatalf("code %q, want %q; body=%s", b.Error.Code, code, rr.Body)
	}
	return b
}

func TestPromotedAttributes_CRUD(t *testing.T) {
	srv, _, set, rec := promote154NewServer(t, []promote.Field{{Name: "attributes.status", Type: promote.TypeNumber}})
	base := "/api/admin/promoted-attributes"

	rr := promote154Do(t, srv, http.MethodPost, base, `{"field":"attributes.region","type":"string"}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rr.Code, rr.Body)
	}
	var created promotedAttributeDTO
	_ = json.Unmarshal(rr.Body.Bytes(), &created)
	if created.Field != "attributes.region" || created.Source != "ui" || created.Status != "applied" || created.CreatedAt == "" {
		t.Errorf("created = %+v", created)
	}
	if _, ok := set.Snapshot().Lookup("attributes.region"); !ok {
		t.Error("Set lacks the new field")
	}

	rr = promote154Do(t, srv, http.MethodGet, base, "")
	var list promotedAttributesListResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &list); err != nil || rr.Code != http.StatusOK {
		t.Fatalf("list: %d %s", rr.Code, rr.Body)
	}
	if list.Limit != 32 || list.Used != 2 || len(list.PromotedAttributes) != 2 ||
		list.PromotedAttributes[0].Source != "config" || list.PromotedAttributes[0].CreatedAt != "" ||
		list.PromotedAttributes[1].Field != "attributes.region" {
		t.Errorf("list = %+v", list)
	}

	// Conflicts ignore case and name the existing source.
	b := promote154Err(t, promote154Do(t, srv, http.MethodPost, base, `{"field":"attributes.Region","type":"bool"}`), 409, "promoted_attribute_conflict")
	if b.Error.Details["source"] != "ui" || b.Error.Details["existing"] != "attributes.region" {
		t.Errorf("details = %v", b.Error.Details)
	}
	b = promote154Err(t, promote154Do(t, srv, http.MethodPost, base, `{"field":"attributes.STATUS","type":"bool"}`), 409, "promoted_attribute_conflict")
	if b.Error.Details["source"] != "config" {
		t.Errorf("details = %v", b.Error.Details)
	}
	// Invalid input.
	b = promote154Err(t, promote154Do(t, srv, http.MethodPost, base, `{"field":"status","type":"string"}`), 400, "bad_request")
	if b.Error.Details["field"] != "field" {
		t.Errorf("details = %v", b.Error.Details)
	}
	b = promote154Err(t, promote154Do(t, srv, http.MethodPost, base, `{"field":"attributes.x","type":"float"}`), 400, "bad_request")
	if b.Error.Details["field"] != "type" {
		t.Errorf("details = %v", b.Error.Details)
	}
	promote154Err(t, promote154Do(t, srv, http.MethodPost, base, `{`), 400, "bad_request")

	// PATCH, matched ignoring case.
	rr = promote154Do(t, srv, http.MethodPatch, base+"/attributes.REGION", `{"type":"number"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("patch: %d %s", rr.Code, rr.Body)
	}
	var patched promotedAttributeDTO
	_ = json.Unmarshal(rr.Body.Bytes(), &patched)
	if patched.Type != "number" || patched.Field != "attributes.region" {
		t.Errorf("patched = %+v", patched)
	}
	promote154Err(t, promote154Do(t, srv, http.MethodPatch, base+"/attributes.region", `{"type":"x"}`), 400, "bad_request")
	promote154Err(t, promote154Do(t, srv, http.MethodPatch, base+"/attributes.region", `nope`), 400, "bad_request")
	promote154Err(t, promote154Do(t, srv, http.MethodPatch, base+"/attributes.status", `{"type":"string"}`), 409, "promoted_attribute_conflict")
	promote154Err(t, promote154Do(t, srv, http.MethodPatch, base+"/attributes.none", `{"type":"string"}`), 404, "not_found")

	// DELETE.
	promote154Err(t, promote154Do(t, srv, http.MethodDelete, base+"/attributes.status", ""), 409, "promoted_attribute_conflict")
	promote154Err(t, promote154Do(t, srv, http.MethodDelete, base+"/attributes.none", ""), 404, "not_found")
	rr = promote154Do(t, srv, http.MethodDelete, base+"/attributes.Region", "")
	if rr.Code != http.StatusNoContent {
		t.Fatalf("delete: %d %s", rr.Code, rr.Body)
	}
	if _, ok := set.Snapshot().Lookup("attributes.region"); ok {
		t.Error("Set still has the deleted field")
	}

	// The audit hook saw every write, failures included, and before and
	// after only on success.
	var creates, updates, deletes, doneCount int
	for _, c := range rec.calls {
		switch c.action {
		case "promoted_attribute.create":
			creates++
		case "promoted_attribute.update":
			updates++
		case "promoted_attribute.delete":
			deletes++
		}
		if c.done {
			doneCount++
		}
	}
	// POST "{" fails before the annotation; the PATCH with a type
	// annotates twice (target, then the requested type).
	if creates != 5 || deletes != 3 || updates < 5 {
		t.Errorf("hook calls: create %d update %d delete %d", creates, updates, deletes)
	}
	if doneCount != 3 {
		t.Errorf("done called %d times, want 3 (create, update, delete)", doneCount)
	}
	first := rec.calls[0]
	if first.field != "attributes.region" || first.details["type"] != "string" || first.before != nil ||
		first.after["field"] != "attributes.region" || first.after["source"] != "ui" || first.after["status"] != "applied" {
		t.Errorf("create call = %+v", first)
	}
	if _, ok := first.after["created_at"]; ok {
		t.Error("audit state carries a timestamp")
	}
	last := rec.calls[len(rec.calls)-1]
	if last.action != "promoted_attribute.delete" || last.before["type"] != "number" || last.after != nil {
		t.Errorf("delete call = %+v", last)
	}
}

// An invalid field is never the audit target; its text is a detail,
// truncated.
func TestPromotedAttributes_AuditTargetOnlyForValidFields(t *testing.T) {
	srv, _, _, rec := promote154NewServer(t, nil)
	long := "attributes." + strings.Repeat("a b", 200)
	promote154Do(t, srv, http.MethodPost, "/api/admin/promoted-attributes", fmt.Sprintf(`{"field":%q,"type":"string"}`, long))
	c := rec.calls[0]
	if c.field != "" {
		t.Errorf("target = %q, want none", c.field)
	}
	if s, _ := c.details["field"].(string); len(s) != promote154AuditFieldMax {
		t.Errorf("details.field length %d", len(s))
	}
	promote154Do(t, srv, http.MethodDelete, "/api/admin/promoted-attributes/nonsense", "")
	if c := rec.calls[1]; c.field != "" || c.details["field"] != "nonsense" {
		t.Errorf("delete call = %+v", c)
	}
}

func TestPromotedAttributes_Limit(t *testing.T) {
	var config []promote.Field
	for i := 0; i < 32; i++ {
		config = append(config, promote.Field{Name: fmt.Sprintf("attributes.c%d", i), Type: promote.TypeString})
	}
	srv, _, _, _ := promote154NewServer(t, config)
	b := promote154Err(t, promote154Do(t, srv, http.MethodPost, "/api/admin/promoted-attributes", `{"field":"attributes.x","type":"string"}`), 409, "promoted_attribute_limit")
	if b.Error.Details["limit"] != float64(32) {
		t.Errorf("details = %v", b.Error.Details)
	}
}

func TestPromotedAttributes_NoRegistry(t *testing.T) {
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}), Extractors: map[string]*ingest.Extractor{}})
	rec := &promote154Recorder{}
	srv.auditPromotion = rec.hook
	promote154Err(t, promote154Do(t, srv, http.MethodGet, "/api/admin/promoted-attributes", ""), 503, "internal_error")
	promote154Err(t, promote154Do(t, srv, http.MethodPost, "/api/admin/promoted-attributes", `{"field":"attributes.a","type":"string"}`), 503, "internal_error")
	promote154Err(t, promote154Do(t, srv, http.MethodDelete, "/api/admin/promoted-attributes/attributes.a", ""), 503, "internal_error")
	// The writes are annotated before the registry check.
	if len(rec.calls) != 2 || rec.calls[0].action != "promoted_attribute.create" || rec.calls[1].action != "promoted_attribute.delete" {
		t.Errorf("calls = %+v", rec.calls)
	}
}

func TestPromotedAttributes_RoutesRegistered(t *testing.T) {
	srv, _, _, _ := promote154NewServer(t, nil)
	for _, r := range []struct{ method, path string }{
		{http.MethodGet, "/api/admin/promoted-attributes"},
		{http.MethodPost, "/api/admin/promoted-attributes"},
		{http.MethodGet, "/api/admin/promoted-attributes/suggest-type?field=attributes.a"},
		{http.MethodPatch, "/api/admin/promoted-attributes/attributes.a"},
		{http.MethodDelete, "/api/admin/promoted-attributes/attributes.a"},
	} {
		rr := promote154Do(t, srv, r.method, r.path, `{}`)
		// chi's own 404 and 405 have no JSON envelope.
		if rr.Code == http.StatusMethodNotAllowed || !strings.Contains(rr.Body.String(), "{") {
			t.Errorf("%s %s: %d", r.method, r.path, rr.Code)
		}
	}
}

func TestPromotedAttributes_SuggestType(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return now }, Promoted: promote.NewSet(nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	ev := func(ts string, v any) ingest.Event {
		e := mkAPIEvent(t, ts, "api", "info", "m")
		e.Attributes = map[string]any{"code": v, "flag": true}
		return e
	}
	if err := mgr.Flush(ctx, []ingest.Event{ev("2026-05-12T13:30:00Z", 200), ev("2026-05-12T13:30:01Z", "n/a")}); err != nil {
		t.Fatal(err)
	}
	now = time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Flush(ctx, []ingest.Event{ev("2026-05-12T14:30:00Z", "404")}); err != nil {
		t.Fatal(err)
	}
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}), Extractors: map[string]*ingest.Extractor{},
		Executor: query.NewExecutor(cat, mgr, nil), FacetSampleSize: 24,
	})

	get := func(field string) suggestPromotedTypeResponse {
		rr := promote154Do(t, srv, http.MethodGet, "/api/admin/promoted-attributes/suggest-type?field="+field, "")
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", field, rr.Code, rr.Body)
		}
		var out suggestPromotedTypeResponse
		_ = json.Unmarshal(rr.Body.Bytes(), &out)
		return out
	}
	code := get("attributes.code")
	if code.Sampled != 3 || code.Segments != 2 || code.Partial || code.Suggested != "string" {
		t.Errorf("code = %+v", code)
	}
	want := map[string]int{"string": 0, "number": 1, "bool": 3}
	for _, tf := range code.Types {
		if tf.WouldntFit != want[tf.Type] {
			t.Errorf("%s wouldnt_fit = %d, want %d", tf.Type, tf.WouldntFit, want[tf.Type])
		}
	}
	if flag := get("attributes.flag"); flag.Suggested != "bool" || flag.Sampled != 3 {
		t.Errorf("flag = %+v", flag)
	}
	if none := get("attributes.none"); none.Sampled != 0 || none.Suggested != "string" || none.Partial {
		t.Errorf("none = %+v", none)
	}
	promote154Err(t, promote154Do(t, srv, http.MethodGet, "/api/admin/promoted-attributes/suggest-type?field=status", ""), 400, "bad_request")
	promote154Err(t, promote154Do(t, srv, http.MethodGet, "/api/admin/promoted-attributes/suggest-type", ""), 400, "bad_request")
}
