package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
)

// #197: a reload picks up added, changed and removed sources, over
// POST /api/admin/reload and SIGHUP.

type reload197 struct {
	dir, path string
	r         *reloader
	srv       *api.Server
	buf       *ingest.Buffer
	ext       *extraction.Registry
	tokens    *ingesttoken.Registry
}

// web is open (no tokens).
const src197Web = `sources:
  - name: web
    extract:
      service: [app]
      message: [msg]
`

// fluentbit needs a token.
const src197Fluentbit = `  - name: fluentbit
    ingest_tokens: [lpk_live_fluentbit]
    extract:
      service: [kubernetes.container_name]
      message: [log]
`

const tok197 = "lpk_live_fluentbit"

func setup197(t *testing.T, yaml string) *reload197 {
	t.Helper()
	dir := t.TempDir()
	h := &reload197{dir: dir, path: filepath.Join(dir, "logpond.yaml")}
	promote154WriteConfig(t, h.path, dir, yaml)
	cfg, err := config.Load(h.path)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	h.r = newReloader(h.path, cfg, nil, logger)
	h.buf = ingest.NewBuffer(1 << 20)
	cat, err := catalog.Open(context.Background(), filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	h.ext = extraction.NewRegistry(cat, logger)
	if err := h.ext.Load(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	tokens := ingesttoken.NewRegistry(cat, logger, nil)
	if err := tokens.Load(context.Background(), cfg, h.ext.Extractors()); err != nil {
		t.Fatal(err)
	}
	h.tokens = tokens
	h.srv = api.New(api.Options{
		Logger:     logger,
		Buffer:     h.buf,
		Metrics:    metrics.New(metrics.Options{FillRatio: h.buf.FillRatio}),
		IngestAuth: tokens.Published(),
		Reload:     h.r.HandleReload,
	})
	tokens.SetSink(h.srv.SetSources)
	h.ext.SetPublish(tokens.ApplyConfig)
	h.r.sourceSink = h.ext.ApplyConfig
	return h
}

func (h *reload197) write(t *testing.T, yaml string) {
	t.Helper()
	promote154WriteConfig(t, h.path, h.dir, yaml)
}

func (h *reload197) post(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/admin/reload", strings.NewReader(body))
	h.srv.Handler().ServeHTTP(rr, req)
	return rr
}

func (h *reload197) ingest(t *testing.T, source, token, line string) (int, []ingest.Event) {
	t.Helper()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest/"+source, strings.NewReader(line))
	req.Header.Set("Content-Type", "application/x-ndjson")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	h.srv.Handler().ServeHTTP(rr, req)
	return rr.Code, h.buf.Drain(100)
}

func (h *reload197) code(t *testing.T, source, token string) int {
	t.Helper()
	code, _ := h.ingest(t, source, token, `{"msg":"x","log":"x"}`)
	return code
}

// reloadVia reloads one way and reports whether the reload succeeded,
// with the HTTP response body ("" for SIGHUP).
type reloadVia struct {
	name string
	do   func(t *testing.T, h *reload197) (bool, string)
}

var reload197Vias = []reloadVia{
	{"http", func(t *testing.T, h *reload197) (bool, string) {
		rr := h.post(t, "")
		return rr.Code == http.StatusOK, rr.Body.String()
	}},
	{"sighup", func(t *testing.T, h *reload197) (bool, string) {
		// What the SIGHUP loop calls. It reports nothing, so success
		// is the reloader taking the new config.
		before := h.r.current
		h.r.ReloadFromSignal(context.Background())
		return h.r.current != before, ""
	}},
}

func eachVia(t *testing.T, fn func(t *testing.T, h func(yaml string) *reload197, reload func(*reload197) (bool, string))) {
	for _, via := range reload197Vias {
		t.Run(via.name, func(t *testing.T) {
			fn(t, func(yaml string) *reload197 { return setup197(t, yaml) },
				func(h *reload197) (bool, string) { return via.do(t, h) })
		})
	}
}

func mustReload(t *testing.T, reload func(*reload197) (bool, string), h *reload197) {
	t.Helper()
	if ok, body := reload(h); !ok {
		t.Fatalf("reload failed: %s", body)
	}
}

func TestReload197_NewSource(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src197Web)
		if code := h.code(t, "fluentbit", tok197); code != http.StatusNotFound {
			t.Fatalf("before reload: %d, want 404", code)
		}
		h.write(t, src197Web+src197Fluentbit)
		mustReload(t, reload, h)
		code, evs := h.ingest(t, "fluentbit", tok197, `{"log":"hello","kubernetes":{"container_name":"api"}}`)
		if code != http.StatusAccepted {
			t.Fatalf("after reload: %d, want 202", code)
		}
		if len(evs) != 1 {
			t.Fatalf("events: %d, want 1", len(evs))
		}
		if evs[0].Service != "api" || evs[0].Message != "hello" || evs[0].Source != "fluentbit" {
			t.Fatalf("event: %+v", evs[0])
		}
		if code := h.code(t, "fluentbit", ""); code != http.StatusUnauthorized {
			t.Fatalf("no token: %d, want 401", code)
		}
	})
}

func TestReload197_NewOpenSource(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src197Web)
		h.write(t, src197Web+"  - name: open\n    extract:\n      message: [msg]\n")
		mustReload(t, reload, h)
		if code := h.code(t, "open", ""); code != http.StatusAccepted {
			t.Fatalf("new open source: %d, want 202", code)
		}
	})
}

func TestReload197_ChangedExtract(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src197Web)
		h.write(t, strings.Replace(src197Web, "service: [app]", `service: [label."com.dokku.app-name"]`, 1))
		mustReload(t, reload, h)
		code, evs := h.ingest(t, "web", "", `{"msg":"hi","app":"old","label":{"com.dokku.app-name":"new"}}`)
		if code != http.StatusAccepted {
			t.Fatalf("ingest: %d", code)
		}
		if len(evs) != 1 {
			t.Fatalf("events: %d, want 1", len(evs))
		}
		if evs[0].Service != "new" {
			t.Fatalf("service = %q, want the new rule's %q", evs[0].Service, "new")
		}
	})
}

func TestReload197_RemovedSource(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src197Web + src197Fluentbit)
		h.write(t, src197Web)
		mustReload(t, reload, h)
		// The removed source had tokens; it must not become open.
		if code := h.code(t, "fluentbit", ""); code != http.StatusNotFound {
			t.Fatalf("removed source, no token: %d, want 404", code)
		}
		// The lookup refuses it, not auth.
		if code := h.code(t, "fluentbit", tok197); code != http.StatusNotFound {
			t.Fatalf("removed source, old token: %d, want 404", code)
		}
	})
}

func TestReload197_OpenSourcesStayOpen(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src197Web + src197Fluentbit)
		h.write(t, src197Web+src197Fluentbit+"retention:\n  max_age: 7d\n")
		mustReload(t, reload, h)
		if code := h.code(t, "web", ""); code != http.StatusAccepted {
			t.Fatalf("after an unrelated reload: %d, want 202", code)
		}
		h.write(t, strings.Replace(src197Web, "message: [msg]", "message: [msg, message]", 1)+src197Fluentbit+"retention:\n  max_age: 7d\n")
		mustReload(t, reload, h)
		if code := h.code(t, "web", ""); code != http.StatusAccepted {
			t.Fatalf("after an extract-only change: %d, want 202", code)
		}
	})
}

func TestReload197_ClosedSourcesStayClosed(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src197Web + src197Fluentbit)
		h.write(t, src197Web+src197Fluentbit+"retention:\n  max_age: 7d\n")
		mustReload(t, reload, h)
		if code := h.code(t, "fluentbit", ""); code != http.StatusUnauthorized {
			t.Fatalf("no token: %d, want 401", code)
		}
		if code := h.code(t, "fluentbit", tok197); code != http.StatusAccepted {
			t.Fatalf("token: %d, want 202", code)
		}
	})
}

// A source that stays but loses its tokens is open (PRD §7.1.5).
func TestReload197_TokensRemovedOpensSource(t *testing.T) {
	eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
		h := setup(src197Web + src197Fluentbit)
		h.write(t, src197Web+strings.Replace(src197Fluentbit, "    ingest_tokens: [lpk_live_fluentbit]\n", "", 1))
		mustReload(t, reload, h)
		if code := h.code(t, "fluentbit", ""); code != http.StatusAccepted {
			t.Fatalf("tokens removed: %d, want 202", code)
		}
	})
}

func TestReload197_InvalidConfigKeepsSources(t *testing.T) {
	cases := []struct{ name, extra, msg string }{
		// Valid YAML, invalid extraction path (#196 validation).
		{"bad path", "      host: ['a..b']\n", "empty segment"},
		{"bad yaml", "      host: [\"unclosed]\n", "yaml"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			eachVia(t, func(t *testing.T, setup func(string) *reload197, reload func(*reload197) (bool, string)) {
				h := setup(src197Web)
				h.write(t, src197Web+src197Fluentbit+c.extra)
				ok, body := reload(h)
				if ok {
					t.Fatal("reload of an invalid config succeeded")
				}
				if body != "" && !strings.Contains(body, c.msg) {
					t.Fatalf("body %s, want %q", body, c.msg)
				}
				if code := h.code(t, "web", ""); code != http.StatusAccepted {
					t.Fatalf("old source after failed reload: %d", code)
				}
				if code := h.code(t, "fluentbit", tok197); code != http.StatusNotFound {
					t.Fatalf("source from the rejected config: %d, want 404", code)
				}
			})
		})
	}
	// The HTTP reload answers 500 with the error.
	h := setup197(t, src197Web)
	h.write(t, src197Web+src197Fluentbit+cases[0].extra)
	if rr := h.post(t, ""); rr.Code != http.StatusInternalServerError {
		t.Fatalf("status %d, want 500: %s", rr.Code, rr.Body)
	}
}

func changedFields(t *testing.T, body string) []string {
	t.Helper()
	var resp reloadResponse
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("decoding %s: %v", body, err)
	}
	return resp.ChangedFields
}

func TestReload197_DryRunKeepsSources(t *testing.T) {
	h := setup197(t, src197Web)
	h.write(t, src197Web+src197Fluentbit)
	rr := h.post(t, `{"dry_run": true}`)
	if rr.Code != http.StatusOK || !slices.Contains(changedFields(t, rr.Body.String()), "sources") {
		t.Fatalf("dry run: %d %s", rr.Code, rr.Body)
	}
	if code := h.code(t, "fluentbit", tok197); code != http.StatusNotFound {
		t.Fatalf("after a dry run: %d, want 404", code)
	}
}

func TestReload197_EnvSourcesWinOverFile(t *testing.T) {
	t.Setenv("LOGPOND_SOURCES_JSON", `[{"name":"web","extract":{"message":["msg"]}}]`)
	h := setup197(t, src197Web)
	h.write(t, src197Web+src197Fluentbit)
	rr := h.post(t, "")
	if rr.Code != http.StatusOK || slices.Contains(changedFields(t, rr.Body.String()), "sources") {
		t.Fatalf("reload: %d %s", rr.Code, rr.Body)
	}
	if code := h.code(t, "fluentbit", tok197); code != http.StatusNotFound {
		t.Fatalf("file source with LOGPOND_SOURCES_JSON set: %d, want 404", code)
	}
}

func TestReload197_ChangedFieldsListsSources(t *testing.T) {
	h := setup197(t, src197Web)
	h.write(t, src197Web+src197Fluentbit)
	rr := h.post(t, "")
	if rr.Code != http.StatusOK || !slices.Contains(changedFields(t, rr.Body.String()), "sources") {
		t.Fatalf("reload: %d %s", rr.Code, rr.Body)
	}
}

func TestReloadSourceChanges(t *testing.T) {
	src := func(name string, tokens []string, msg ...string) config.Source {
		return config.Source{Name: name, IngestTokens: tokens, Extract: map[string][]string{"message": msg}}
	}
	cfg := func(s ...config.Source) *config.Config { return &config.Config{Sources: s} }
	cur := cfg(src("a", nil, "msg"), src("b", []string{"t1"}, "msg"), src("c", nil, "msg"), src("d", nil, "msg"))
	cases := []struct {
		name                    string
		next                    *config.Config
		added, removed, changed []string
	}{
		{"reorder", cfg(src("d", nil, "msg"), src("c", nil, "msg"), src("b", []string{"t1"}, "msg"), src("a", nil, "msg")), nil, nil, nil},
		{"add, remove, extract and token changes",
			cfg(src("a", nil, "log"), src("b", []string{"t2"}, "msg"), src("d", nil, "msg"), src("e", nil, "msg")),
			[]string{"e"}, []string{"c"}, []string{"a", "b"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			added, removed, changed := sourceChanges(cur, c.next)
			if !slices.Equal(added, c.added) || !slices.Equal(removed, c.removed) || !slices.Equal(changed, c.changed) {
				t.Fatalf("got added=%v removed=%v changed=%v", added, removed, changed)
			}
		})
	}
}
