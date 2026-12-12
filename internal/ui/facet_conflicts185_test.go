package ui

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
)

// newFC185 is newFC155 with a UI facet "rid" (number, cap 9) stored
// first and then hidden by a config facet of the same name.
func newFC185(t *testing.T) fc155Env {
	t.Helper()
	e := newFC155(t)
	if _, err := e.reg.CreateUI(context.Background(), facets.CreateInput{Name: "rid", Field: "attributes.rid", CardinalityCap: 9, ValueType: "number"}); err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Facets.Builtin.Level.Cap = 10
	cfg.Facets.Custom = []config.CustomFacet{{Name: "rid", Field: "attributes.request_id"}}
	if err := e.reg.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	return e
}

// #185: a config custom facet that hides a UI facet of the same name
// shows the conflict on its Facets tab row with #155's warning badge,
// not only in the startup log, and offers to delete the hidden facet.
func TestFacetConflicts185_ConfigHidesUIFacetShowsBadge(t *testing.T) {
	e := newFC185(t)
	html := e.do(http.MethodGet, "/ui/admin/facets", nil).Body.String()
	rid := fc155Row(t, html, "rid")
	for _, want := range []string{
		`<span class="fc185-name">rid</span>`,
		`<span class="fc155-badge" title="A facet added on this tab also uses this name (attributes.rid, cap 9). It is hidden while config defines rid.">config wins, UI facet hidden</span>`,
		`hx-delete="/ui/admin/facets/rid"`,
		`hx-confirm="Delete the hidden UI facet rid (attributes.rid)? The config facet stays."`,
		">Delete UI facet</button>",
		"data-auth-error",
	} {
		if !strings.Contains(rid, want) {
			t.Errorf("rid row missing %q: %s", want, rid)
		}
	}
	if strings.Contains(fc155Row(t, html, "service"), "UI facet hidden") {
		t.Error("service row has the conflict badge")
	}
}

func TestFacetConflicts185_DeleteHiddenUIFacet(t *testing.T) {
	e := newFC185(t)
	rr := e.do(http.MethodDelete, "/ui/admin/facets/rid", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("delete = %d %s", rr.Code, rr.Body)
	}
	rid := fc155Row(t, rr.Body.String(), "rid")
	if strings.Contains(rid, "fc155-badge") || strings.Contains(rid, "Delete UI facet") || !strings.Contains(rid, "attributes.request_id") {
		t.Errorf("rid row after delete: %s", rid)
	}
	// Nothing left to delete: the config facet stays.
	if rr := e.do(http.MethodDelete, "/ui/admin/facets/rid", nil); rr.Code != http.StatusConflict {
		t.Errorf("second delete = %d %s", rr.Code, rr.Body)
	}
	e.rec.Flush()
	var del []string
	for _, r := range e.rec.Rows() {
		if r.Action == "facet.delete" && r.Outcome == "success" {
			del = append(del, r.DetailsJSON)
		}
	}
	if len(del) != 1 || !strings.Contains(del[0], `"field":"attributes.rid"`) || !strings.Contains(del[0], `"value_type":"number"`) {
		t.Errorf("delete audit = %v", del)
	}
}

// #185: a custom facet's cap takes 1-1000 on the tab; empty leaves it
// alone on a row and means the default on create.
func TestFacetConflicts185_CustomCapMessages(t *testing.T) {
	e := newFC155(t)
	const msg = "Cap must be a whole number from 1 to 1000."
	if rr := e.do(http.MethodPost, "/ui/admin/facets", url.Values{"name": {"rid"}, "field": {"attributes.rid"}, "cardinality_cap": {""}}); rr.Code != 200 {
		t.Fatalf("create with an empty cap = %d %s", rr.Code, rr.Body)
	}
	if d, _ := e.reg.Get("rid"); d.CardinalityCap != 50 {
		t.Errorf("empty cap on create: %+v", d)
	}
	for _, bad := range []string{"5000", "abc", "0", "-1"} {
		rr := e.do(http.MethodPost, "/ui/admin/facets", url.Values{"name": {"x"}, "field": {"attributes.x"}, "cardinality_cap": {bad}})
		if rr.Code != 400 || strings.TrimSpace(rr.Body.String()) != msg {
			t.Errorf("create %q = %d %s", bad, rr.Code, rr.Body)
		}
		rr = e.do(http.MethodPatch, "/ui/admin/facets/rid", url.Values{"cardinality_cap": {bad}})
		if rr.Code != 400 || strings.TrimSpace(rr.Body.String()) != msg {
			t.Errorf("patch %q = %d %s", bad, rr.Code, rr.Body)
		}
	}
	if _, ok := e.reg.Get("x"); ok {
		t.Error("refused create stored a facet")
	}
	if rr := e.do(http.MethodPatch, "/ui/admin/facets/rid", url.Values{"cardinality_cap": {""}, "display_label": {"Request"}}); rr.Code != 200 {
		t.Fatal(rr.Body)
	}
	if d, _ := e.reg.Get("rid"); d.CardinalityCap != 50 || d.DisplayLabel != "Request" {
		t.Errorf("empty cap on a row: %+v", d)
	}
	// A built-in row keeps its own message.
	if rr := e.do(http.MethodPatch, "/ui/admin/facets/host", url.Values{"cardinality_cap": {"5000"}}); rr.Code != 400 || !strings.Contains(rr.Body.String(), "or empty to remove it") {
		t.Errorf("built-in = %d %s", rr.Code, rr.Body)
	}
}

// The Add facet modal shows a refused create in its own error line.
func TestFacetConflicts185_AddModalErrorLine(t *testing.T) {
	e := newFC155(t)
	body := e.do(http.MethodGet, "/admin/facets", nil).Body.String()
	i := strings.Index(body, `aria-label="Add facet"`)
	if i < 0 {
		t.Fatalf("no Add facet modal: %s", body)
	}
	modal := body[i:]
	modal = modal[:strings.Index(modal, "</form>")]
	for _, want := range []string{"data-auth-form", "data-auth-error"} {
		if !strings.Contains(modal, want) {
			t.Errorf("modal missing %q: %s", want, modal)
		}
	}
}
