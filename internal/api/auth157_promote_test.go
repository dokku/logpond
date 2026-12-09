package api

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
)

// auth157PromoteServer is #154's promotion server with the real audit
// hook and an audittest recorder (plan 19a items 6 and 7).
func auth157PromoteServer(t *testing.T) (*Server, *audittest.Rec) {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	set := promote.NewSet(nil)
	reg := promote.NewRegistry(cat, set, nil)
	if err := reg.Load(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	rec := audittest.NewWithCatalog(t, cat)
	buf := ingest.NewBuffer(1 << 20)
	srv := New(Options{
		Buffer:     buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		Extractors: map[string]*ingest.Extractor{},
		Catalog:    cat,
		Promoted:   set,
		Promotions: reg,
		Audit:      rec.Recorder,
	})
	return srv, rec
}

func TestAuth157_PromotionWritesRecordOneRowEach(t *testing.T) {
	srv, rec := auth157PromoteServer(t)
	steps := []struct {
		method, path, body string
		status             int
		action             string
		diff               string
	}{
		{http.MethodPost, "/api/admin/promoted-attributes", `{"field":"attributes.region","type":"string"}`, 201, "promoted_attribute.create", `"after":{`},
		{http.MethodPatch, "/api/admin/promoted-attributes/attributes.region", `{"type":"number"}`, 200, "promoted_attribute.update", `"before":{`},
		{http.MethodDelete, "/api/admin/promoted-attributes/attributes.region", ``, 204, "promoted_attribute.delete", `"before":{`},
	}
	for i, st := range steps {
		rr := promote154Do(t, srv, st.method, st.path, st.body)
		if rr.Code != st.status {
			t.Fatalf("%s %s = %d %s", st.method, st.path, rr.Code, rr.Body)
		}
		rec.Flush()
		rows := rec.Rows()
		if len(rows) != i+1 {
			t.Fatalf("after %s: %d rows, want %d", st.action, len(rows), i+1)
		}
		r := rows[i]
		if r.Action != st.action || r.Outcome != "success" || r.TargetType != "promoted_attribute" || r.TargetID != "attributes.region" {
			t.Errorf("row %d = %+v", i, r)
		}
		if !strings.Contains(r.DetailsJSON, st.diff) {
			t.Errorf("%s details %s, want %s", st.action, r.DetailsJSON, st.diff)
		}
	}
}

func TestAuth157_PromotionFailureRecordsErrorCode(t *testing.T) {
	srv, rec := auth157PromoteServer(t)
	rr := promote154Do(t, srv, http.MethodDelete, "/api/admin/promoted-attributes/attributes.nothing", ``)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("delete missing = %d", rr.Code)
	}
	rec.Flush()
	rows := rec.Rows()
	if len(rows) != 1 || rows[0].Outcome != "failure" || rows[0].ErrorCode != "not_found" || rows[0].Action != "promoted_attribute.delete" {
		t.Fatalf("rows = %+v", rows)
	}
}
