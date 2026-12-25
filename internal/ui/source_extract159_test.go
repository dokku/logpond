package ui

import (
	"context"
	"encoding/json"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/audit/audittest"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/ingesttoken"
)

type extract159Sampler struct {
	lines []string
	err   error
	calls int
	// tooLarge marks every sample as too large to keep.
	tooLarge bool
}

func (s *extract159Sampler) Latest(_ context.Context, _ string, n, _ int, pin extraction.SamplePin) ([]extraction.Sample, extraction.SamplePin, error) {
	s.calls++
	if pin.IsZero() {
		pin = extraction.SamplePin{To: time.Now().UTC(), Window: extraction.Window24h}
	}
	var out []extraction.Sample
	for i, l := range s.lines {
		if i == n {
			break
		}
		if s.tooLarge {
			out = append(out, extraction.Sample{Timestamp: pin.To, TooLarge: true})
			continue
		}
		out = append(out, extraction.Sample{Raw: l, Timestamp: pin.To})
	}
	return out, pin, s.err
}

type extract159Env struct {
	ext     *extraction.Registry
	sampler *extract159Sampler
	rec     *audittest.Rec
	h       http.Handler
	cfg     *config.Config
}

// extract159Server mounts the UI behind auth.Access (sign-in off) with
// the extraction registry. default has timestamp set by the config.
func extract159Server(t *testing.T, cfg *config.Config) *extract159Env {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	if cfg == nil {
		cfg = cfg160(config.Source{Name: "default", Extract: map[string][]string{"timestamp": {"ts"}}}, config.Source{Name: "web"})
	}
	ext := extraction.NewRegistry(cat, nil)
	if err := ext.Load(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	reg := ingesttoken.NewRegistry(cat, nil, nil)
	if err := reg.Load(ctx, cfg, ext.Extractors()); err != nil {
		t.Fatal(err)
	}
	ext.SetPublish(reg.ApplyConfig)
	sampler := &extract159Sampler{lines: []string{
		`{"ts":"2026-01-02T03:04:05Z","msg":"one","app":"api","k8s":{"labels":{"app.kubernetes.io/name":"api"}}}`,
		`{"ts":"2026-01-02T03:04:06Z","message":"two"}`,
	}}
	rec := audittest.NewWithCatalog(t, cat)
	s, err := New(Options{Catalog: cat, IngestTokens: reg, Audit: rec.Recorder, Extraction: ext, ExtractSampler: sampler})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Use(auth.Access(auth.AccessOptions{Audit: rec.Recorder, Router: r}))
	s.Register(r)
	return &extract159Env{ext: ext, sampler: sampler, rec: rec, h: r, cfg: cfg}
}

func (e *extract159Env) save(t *testing.T, source string, rev int, fields map[string][]string) {
	t.Helper()
	if _, err := e.ext.Save(context.Background(), "", source, rev, fields); err != nil {
		t.Fatal(err)
	}
}

func rules159(t *testing.T, rev string, fields map[string][]string) url.Values {
	t.Helper()
	b, _ := json.Marshal(fields)
	return url.Values{"revision": {rev}, "rules": {string(b)}}
}

const extract159UI = "/ui/admin/sources/default"

func TestExtract159_ViewTab(t *testing.T) {
	e := extract159Server(t, nil)
	e.save(t, "default", 0, map[string][]string{"message": {"msg", "message"}})
	e.save(t, "default", 1, map[string][]string{"service": {"app"}})

	// The Tokens tab links to the rules; the list row counts them.
	rr := sources160Do(t, e.h, "GET", extract159UI, nil)
	body := rr.Body.String()
	for _, want := range []string{`class="src-tabs"`, `Extraction rules`, `2 UI rules`, `+ Create token`} {
		if !strings.Contains(body, want) {
			t.Errorf("tokens tab lacks %q", want)
		}
	}
	if strings.Contains(body, "Edit rules") {
		t.Error("tokens tab shows Edit rules")
	}

	rr = sources160Do(t, e.h, "GET", extract159UI+"?tab=rules", nil)
	body = rr.Body.String()
	if rr.Code != 200 || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("rules tab = %d %v", rr.Code, rr.Header())
	}
	for _, want := range []string{
		`Edit rules`, `config file`, `<code class="ex-chip">msg</code>`, `<code class="ex-chip">ts</code>`, `not set`,
		`hx-get="/ui/admin/sources/default/extract/hits"`, `Version 2`, `<strong>v2</strong>`, `service: set to app`,
		`extract/edit?version=1`, `Copy as YAML`, "extract:\n  message:\n    - &#39;msg&#39;",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("rules tab lacks %q", want)
		}
	}
	if strings.Contains(body, "+ Create token</button>") || e.sampler.calls != 0 {
		t.Errorf("rules tab shows the token button, or ran %d searches", e.sampler.calls)
	}

	// The hits fragment counts matches and misses.
	rr = sources160Do(t, e.h, "GET", extract159UI+"/extract/hits", nil)
	body = rr.Body.String()
	for _, want := range []string{`2 matched`, `1 matched`, `1 left empty`, `2 fall back to info`, `Refresh`} {
		if !strings.Contains(body, want) {
			t.Errorf("hits lack %q in %s", want, body)
		}
	}
	if strings.Contains(body, `hx-trigger="load"`) || e.sampler.calls != 1 {
		t.Errorf("hits fragment reloads itself, or ran %d searches", e.sampler.calls)
	}
	e.sampler.err = extraction.ErrSamplesUnavailable
	if body := sources160Do(t, e.h, "GET", extract159UI+"/extract/hits", nil).Body.String(); !strings.Contains(body, "some segments are unavailable") {
		t.Errorf("failed sample not shown: %s", body)
	}
}

func TestExtract159_ConflictBuiltInAndInvalid(t *testing.T) {
	cfg := cfg160(config.Source{Name: "default"})
	e := extract159Server(t, cfg)
	e.save(t, "default", 0, map[string][]string{"message": {"msg"}, "host": {"node"}})
	// The config takes message over; host's stored path stops parsing.
	next := cfg160(config.Source{Name: "default", Extract: map[string][]string{"message": {"message"}}})
	e.ext.ApplyConfig(next)
	body := sources160Do(t, e.h, "GET", extract159UI+"?tab=rules", nil).Body.String()
	for _, want := range []string{`Config wins.`, `Delete the UI rule`, `1 conflict`, `>conflict<`} {
		if !strings.Contains(body, want) {
			t.Errorf("conflict view lacks %q", want)
		}
	}

	// A source with no sources key in the config shows built-in paths.
	b := extract159Server(t, &config.Config{SourcesBuiltin: true, Sources: []config.Source{{Name: "default", Extract: map[string][]string{"message": {"message", "msg"}}}}})
	body = sources160Do(t, b.h, "GET", extract159UI+"?tab=rules", nil).Body.String()
	if !strings.Contains(body, "built-in") || strings.Contains(body, "config file") {
		t.Errorf("built-in view: %s", body)
	}
	if list := sources160Do(t, b.h, "GET", extract159UI, nil).Body.String(); !strings.Contains(list, "built-in rules") {
		t.Errorf("list row lacks built-in rules")
	}
}

func editState159(t *testing.T, body string) editorState {
	t.Helper()
	m := regexp.MustCompile(`x-data="extractRules\(([^"]*)\)"`).FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("no editor state in %s", body)
	}
	var st editorState
	if err := json.Unmarshal([]byte(html.UnescapeString(m[1])), &st); err != nil {
		t.Fatalf("editor state %q: %v", m[1], err)
	}
	return st
}

func TestExtract159_EditForm(t *testing.T) {
	e := extract159Server(t, nil)
	e.save(t, "default", 0, map[string][]string{"message": {"msg"}})
	rr := sources160Do(t, e.h, "GET", extract159UI+"/extract/edit", nil)
	body := rr.Body.String()
	if rr.Code != 200 || e.sampler.calls != 0 {
		t.Fatalf("edit = %d, %d searches", rr.Code, e.sampler.calls)
	}
	st := editState159(t, body)
	if st.Mode != "edit" || st.Revision != 1 || st.MaxPaths != extraction.MaxPaths || len(st.Fields) != 5 {
		t.Fatalf("state = %+v", st)
	}
	byName := map[string]editorField{}
	for _, f := range st.Fields {
		byName[f.Name] = f
	}
	if f := byName["timestamp"]; !f.ReadOnly || f.OriginLabel != "config file" || len(f.Paths) != 1 {
		t.Errorf("timestamp = %+v", f)
	}
	if f := byName["message"]; f.ReadOnly || !f.HasRule || len(f.Paths) != 1 || f.Paths[0] != "msg" {
		t.Errorf("message = %+v", f)
	}
	if f := byName["level"]; f.ReadOnly || f.HasRule || f.Paths == nil || len(f.Paths) != 0 {
		t.Errorf("level = %+v", f)
	}
	for _, want := range []string{`Save rules`, `id="extract-preview"`, `id="ex-paste"`, `Cancel`} {
		if !strings.Contains(body, want) {
			t.Errorf("edit form lacks %q", want)
		}
	}
	if strings.Contains(body, ">Edit rules<") {
		t.Error("edit form shows Edit rules")
	}

	// A saved version to look at.
	e.save(t, "default", 1, map[string][]string{"message": {"message"}})
	body = sources160Do(t, e.h, "GET", extract159UI+"/extract/edit?version=1", nil).Body.String()
	st = editState159(t, body)
	if st.Mode != "version" || st.Version != 1 || st.Revision != 2 {
		t.Fatalf("version state = %+v", st)
	}
	for _, f := range st.Fields {
		if !f.ReadOnly {
			t.Errorf("%s is editable in a version", f.Name)
		}
		if f.Name == "message" && (len(f.Paths) != 1 || f.Paths[0] != "msg") {
			t.Errorf("message = %+v", f)
		}
	}
	for _, want := range []string{`looking at version 1`, `Restore version 1`, `Back to version 2`} {
		if !strings.Contains(body, want) {
			t.Errorf("version view lacks %q", want)
		}
	}
	// On the built-in source a version with no rule for a field shows
	// the built-in paths a restore would bring back.
	b := extract159Server(t, &config.Config{SourcesBuiltin: true, Sources: []config.Source{{Name: "default", Extract: map[string][]string{"message": {"message", "msg"}}}}})
	b.save(t, "default", 0, map[string][]string{"host": {"node"}})
	b.save(t, "default", 1, map[string][]string{"message": {"m"}})
	st = editState159(t, sources160Do(t, b.h, "GET", extract159UI+"/extract/edit?version=1", nil).Body.String())
	for _, f := range st.Fields {
		if f.Name == "message" && (f.OriginLabel != "built-in" || len(f.Paths) != 2 || f.Paths[0] != "message") {
			t.Errorf("built-in message in a version = %+v", f)
		}
		if f.Name == "level" && (f.OriginLabel != "not set" || len(f.Paths) != 0) {
			t.Errorf("unset level in a version = %+v", f)
		}
	}
	if rr := sources160Do(t, e.h, "GET", extract159UI+"/extract/edit?version=9", nil); rr.Code != 404 {
		t.Errorf("missing version = %d", rr.Code)
	}
	if rr := sources160Do(t, e.h, "GET", "/ui/admin/sources/ghost/extract/edit", nil); rr.Code != 404 {
		t.Errorf("unknown source = %d", rr.Code)
	}
}

func previewResult159(t *testing.T, body string) previewResult {
	t.Helper()
	m := regexp.MustCompile(`data-result="([^"]*)"`).FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("no data-result in %s", body)
	}
	var res previewResult
	if err := json.Unmarshal([]byte(html.UnescapeString(m[1])), &res); err != nil {
		t.Fatal(err)
	}
	return res
}

func TestExtract159_PreviewFragment(t *testing.T) {
	e := extract159Server(t, nil)
	form := rules159(t, "0", map[string][]string{"message": {"msg"}, "service": {`k8s.labels."app.kubernetes.io/name"`}})
	form.Set("events", "{\"msg\":\"pasted <b>\"}\nnot json\n")
	rr := sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", form)
	body := rr.Body.String()
	if rr.Code != 200 || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("preview = %d %v %s", rr.Code, rr.Header(), body)
	}
	res := previewResult159(t, body)
	if !res.OK || res.Stored != 2 || res.Pasted != 2 || res.Changed != 1 || res.Sample.Window != "24h" || res.Sample.To == "" {
		t.Fatalf("result = %+v", res)
	}
	if f := res.Fields["message"]; f.Matched != 1 || f.Total != 2 || f.MatchedBefore != 0 || f.TotalBefore != 2 || len(f.Hits) != 1 || f.Hits[0] != 2 || f.Miss != "1 left empty" || f.Pasted != "pasted: 1 of 1" {
		t.Errorf("message = %+v", f)
	}
	for _, want := range []string{
		`class="ex-event ex-changed"`, `<strong>one</strong>`, `no path matched`, `pasted 1`, `pasted &lt;b&gt;`,
		`Not a JSON object: ingest would skip this line.`, `Only changed (1)`,
		// The tree's paths: a dotted key is escaped, and picked keys are tagged.
		`data-path="k8s.labels.&#34;app.kubernetes.io/name&#34;"`, `ex-key-message`, `<span class="ex-key-tag">service</span>`,
		`x-on:click="pickKey($el)"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("preview lacks %q", want)
		}
	}
	// Every path the tree offers parses and resolves.
	for _, m := range regexp.MustCompile(`data-path="([^"]*)"`).FindAllStringSubmatch(body, -1) {
		if _, err := fieldpath.Parse(html.UnescapeString(m[1])); err != nil {
			t.Errorf("tree path %q: %v", m[1], err)
		}
	}

	// Errors come back in the result, with no rows, as a 200 the editor reads.
	rr = sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", rules159(t, "0", map[string][]string{"message": {"ok", "a..b"}}))
	res = previewResult159(t, rr.Body.String())
	if rr.Code != 200 || res.OK || len(res.Errors) != 1 || res.Errors[0].Field != "message" || res.Errors[0].Index != 1 {
		t.Fatalf("invalid preview = %d %+v", rr.Code, res)
	}

	// The pin is honoured with one search; a version preview is read-only.
	e.save(t, "default", 0, map[string][]string{"message": {"message"}})
	calls := e.sampler.calls
	pinned := url.Values{"revision": {"1"}, "version": {"1"}, "sample_to": {time.Now().UTC().Format(time.RFC3339Nano)}, "sample_window": {"24h"}}
	body = sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", pinned).Body.String()
	if e.sampler.calls != calls+1 || strings.Contains(body, "pickKey") || !strings.Contains(body, "ex-key") {
		t.Errorf("version preview: %d searches, body %s", e.sampler.calls-calls, body)
	}

	// A failed search keeps the pasted results.
	e.sampler.err = extraction.ErrSamplesTooLarge
	form = url.Values{"revision": {"1"}, "rules": {"{}"}, "events": {`{"message":"x"}`}}
	body = sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", form).Body.String()
	if !strings.Contains(body, "the search was too large") || !strings.Contains(body, "pasted 1") {
		t.Errorf("failed search: %s", body)
	}
	e.sampler.err = nil

	// Over a limit, the result carries the sentence and no rows; over
	// the form's cap is a 413 for the form's error line.
	form = url.Values{"rules": {"{}"}, "events": {strings.Repeat("{}\n", extraction.MaxLines+1)}}
	rr = sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", form)
	if res := previewResult159(t, rr.Body.String()); res.OK || !strings.Contains(res.Message, "50") {
		t.Errorf("51 lines = %d %+v", rr.Code, res)
	}
	form = url.Values{"rules": {"{}"}, "events": {strings.Repeat(`"`, extraction.MaxLinesBytes)}}
	if rr := sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", form); rr.Code != 200 {
		t.Errorf("256 KiB of quotes = %d %.200s", rr.Code, rr.Body.String())
	}
	form = url.Values{"rules": {"{}"}, "events": {strings.Repeat("a", maxExtractPreviewForm)}}
	if rr := sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", form); rr.Code != 413 {
		t.Errorf("over the form cap = %d", rr.Code)
	}

	// A version that isn't a number is never a preview of the current rules.
	rr = sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", url.Values{"version": {"abc"}})
	if res := previewResult159(t, rr.Body.String()); res.OK || !strings.Contains(res.Message, "no longer kept") {
		t.Errorf("version=abc = %d %+v", rr.Code, res)
	}
	// A bad pasted line is named by its line in the textarea.
	form = url.Values{"rules": {"{}"}, "events": {"\n{}\n\nnot json"}}
	if body := sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", form).Body.String(); !strings.Contains(body, "Line 4 isn&#39;t a JSON object") {
		t.Errorf("bad line number: %s", body)
	}
	// A form that isn't readable is a 400, not a 413.
	req := httptest.NewRequest("POST", extract159UI+"/extract/preview", strings.NewReader("rules=%zz"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	bad := httptest.NewRecorder()
	e.h.ServeHTTP(bad, req)
	if bad.Code != 400 {
		t.Errorf("unreadable form = %d", bad.Code)
	}
	// With no stored events the filter row is left out.
	lines := e.sampler.lines
	e.sampler.lines = nil
	body = sources160Do(t, e.h, "POST", extract159UI+"/extract/preview", url.Values{"rules": {"{}"}}).Body.String()
	if strings.Contains(body, "Only changed") || !strings.Contains(body, "No events from this source") {
		t.Errorf("empty sample: %s", body)
	}
	e.sampler.lines = lines
	// Events too large to keep are said to be that, not absent.
	e.sampler.tooLarge = true
	if body := sources160Do(t, e.h, "GET", extract159UI+"/extract/hits", nil).Body.String(); !strings.Contains(body, "too large to preview") || strings.Contains(body, "No events from this source") {
		t.Errorf("too large hits: %s", body)
	}
	e.sampler.tooLarge = false

	e.rec.Flush()
	if rows := e.rec.Rows(); len(rows) != 0 {
		t.Errorf("previews were audited: %+v", rows)
	}
	if st, msg := extractErrorMessage(extraction.ErrConfigured); st != 409 || !strings.Contains(msg, "in the config again") {
		t.Errorf("ErrConfigured = %d %q", st, msg)
	}
}

// A source from LOGPOND_SOURCES_JSON is told to change the variable and
// restart, not to edit the file and reload.
func TestExtract159_EnvConfig(t *testing.T) {
	cfg := cfg160(config.Source{Name: "default", Extract: map[string][]string{"timestamp": {"ts"}}})
	cfg.SourcesFromJSON = true
	e := extract159Server(t, cfg)
	body := sources160Do(t, e.h, "GET", extract159UI+"?tab=rules", nil).Body.String()
	if !strings.Contains(body, "change <code>LOGPOND_SOURCES_JSON</code>, then restart") || strings.Contains(body, "then reload") || !strings.Contains(body, "env var") {
		t.Errorf("env view: %s", body)
	}
	rr := sources160Do(t, e.h, "PUT", extract159UI+"/extract", rules159(t, "0", map[string][]string{"timestamp": {"time"}}))
	if rr.Code != 409 || !strings.Contains(rr.Body.String(), "change LOGPOND_SOURCES_JSON and restart") {
		t.Errorf("env conflict = %d %s", rr.Code, rr.Body.String())
	}
	file := extract159Server(t, nil)
	rr = sources160Do(t, file.h, "PUT", extract159UI+"/extract", rules159(t, "0", map[string][]string{"timestamp": {"time"}}))
	if rr.Code != 409 || !strings.Contains(rr.Body.String(), "sources[].extract.timestamp in the config") {
		t.Errorf("file conflict = %d %s", rr.Code, rr.Body.String())
	}
}

func TestExtract159_Writes(t *testing.T) {
	e := extract159Server(t, nil)
	// A first save offers to remove the rules again.
	rr := sources160Do(t, e.h, "PUT", extract159UI+"/extract", rules159(t, "0", map[string][]string{"message": {"msg"}}))
	body := rr.Body.String()
	if rr.Code != 200 || !strings.Contains(body, "Saved as version 1.") || !strings.Contains(body, "Undo: remove these rules") || !strings.Contains(body, `id="sources-pane"`) {
		t.Fatalf("first save = %d %s", rr.Code, body)
	}
	// A second offers to restore the version before.
	body = sources160Do(t, e.h, "PUT", extract159UI+"/extract", rules159(t, "1", map[string][]string{"message": {"message"}})).Body.String()
	if !strings.Contains(body, "Saved as version 2.") || !strings.Contains(body, "Undo: restore version 1") {
		t.Fatalf("second save: %s", body)
	}
	// The same rules again save nothing.
	body = sources160Do(t, e.h, "PUT", extract159UI+"/extract", rules159(t, "2", map[string][]string{"message": {"message"}})).Body.String()
	if !strings.Contains(body, "Nothing changed") || strings.Contains(body, "Saved as version") {
		t.Fatalf("no-op save: %s", body)
	}

	// Refusals keep the pane: a short error body, and the stale one
	// names the current revision for the editor.
	rr = sources160Do(t, e.h, "PUT", extract159UI+"/extract", rules159(t, "1", map[string][]string{"message": {"m"}}))
	if rr.Code != 409 || rr.Header().Get("X-Extract-Stale") != "2" || !strings.Contains(rr.Body.String(), "saved version 2 while you were editing") || strings.Contains(rr.Body.String(), "sources-pane") {
		t.Errorf("stale save = %d %v %s", rr.Code, rr.Header(), rr.Body.String())
	}
	rr = sources160Do(t, e.h, "PUT", extract159UI+"/extract", rules159(t, "2", map[string][]string{"timestamp": {"t"}, "host": {"h"}}))
	if rr.Code != 409 || !strings.Contains(rr.Body.String(), "The config now sets timestamp") {
		t.Errorf("config conflict = %d %s", rr.Code, rr.Body.String())
	}
	rr = sources160Do(t, e.h, "PUT", extract159UI+"/extract", rules159(t, "2", map[string][]string{"host": {"a..b"}}))
	if rr.Code != 400 || !strings.Contains(rr.Body.String(), "1 path needs fixing") {
		t.Errorf("invalid save = %d %s", rr.Code, rr.Body.String())
	}
	if rr := sources160Do(t, e.h, "PUT", extract159UI+"/extract", url.Values{"revision": {"2"}}); rr.Code != 400 {
		t.Errorf("save with no rules = %d", rr.Code)
	}

	// Restore and the resets answer with the pane and a notice. htmx
	// sends a DELETE's values in the query.
	body = sources160Do(t, e.h, "POST", extract159UI+"/extract/versions/1/restore", url.Values{"revision": {"2"}}).Body.String()
	if !strings.Contains(body, "Restored version 1 as version 3.") || !strings.Contains(body, `<code class="ex-chip">msg</code>`) {
		t.Fatalf("restore: %s", body)
	}
	if rr := sources160Do(t, e.h, "POST", extract159UI+"/extract/versions/9/restore", url.Values{"revision": {"3"}}); rr.Code != 404 {
		t.Errorf("restore of a missing version = %d", rr.Code)
	}
	body = sources160Do(t, e.h, "DELETE", extract159UI+"/extract/message?revision=3", nil).Body.String()
	if !strings.Contains(body, "Removed the UI rule for message. Saved as version 4.") {
		t.Fatalf("reset field: %s", body)
	}
	body = sources160Do(t, e.h, "DELETE", extract159UI+"/extract?revision=4", nil).Body.String()
	if !strings.Contains(body, "Nothing changed") {
		t.Fatalf("reset all with no rules: %s", body)
	}

	e.rec.Flush()
	got := map[string]int{}
	for _, r := range e.rec.Rows() {
		if strings.Contains(r.Action, "/") {
			t.Errorf("recorded under the route: %+v", r)
		}
		got[r.Action+" "+r.Outcome] += max(r.RepeatCount, 1)
	}
	for k, n := range map[string]int{
		"source.extract.update success": 2, "source.extract.update failure": 4,
		"source.extract.restore success": 1, "source.extract.restore failure": 1, "source.extract.reset success": 1,
	} {
		if got[k] != n {
			t.Errorf("audit rows %q = %d, want %d (all: %v)", k, got[k], n, got)
		}
	}
}

func TestExtract159_SourceNotInConfig(t *testing.T) {
	e := extract159Server(t, nil)
	e.save(t, "web", 0, map[string][]string{"message": {"msg"}})
	e.ext.ApplyConfig(cfg160(e.cfg.Sources[0]))

	body := sources160Do(t, e.h, "GET", "/ui/admin/sources/web", nil).Body.String()
	for _, want := range []string{`not in config`, `1 inactive rule`, `Its tokens and rules don't apply`, `<code class="ex-chip">msg</code>`, `Copy as YAML`,
		`hx-delete="/ui/admin/sources/web/extract"`, `Delete rules`} {
		if !strings.Contains(body, want) {
			t.Errorf("orphan detail lacks %q in %s", want, body)
		}
	}
	if strings.Contains(body, "Edit rules") || strings.Contains(body, "src-tabs") {
		t.Error("orphan detail offers editing")
	}
	if rr := sources160Do(t, e.h, "PUT", "/ui/admin/sources/web/extract", rules159(t, "1", map[string][]string{"message": {"m"}})); rr.Code != 404 {
		t.Errorf("save on an orphan = %d", rr.Code)
	}
	if rr := sources160Do(t, e.h, "GET", "/ui/admin/sources/web/extract/edit", nil); rr.Code != 404 {
		t.Errorf("edit on an orphan = %d", rr.Code)
	}
	rr := sources160Do(t, e.h, "DELETE", "/ui/admin/sources/web/extract", nil)
	body = rr.Body.String()
	if rr.Code != 200 || !strings.Contains(body, "Deleted the extraction rules of web.") || strings.Contains(body, ">web<") {
		t.Fatalf("delete = %d %s", rr.Code, body)
	}
	if _, ok := e.ext.View("web"); ok {
		t.Error("web still has rules")
	}
	e.rec.Flush()
	found := false
	for _, r := range e.rec.Rows() {
		found = found || (r.Action == "source.extract.delete" && r.Outcome == "success")
	}
	if !found {
		t.Errorf("no delete row: %+v", e.rec.Rows())
	}
}

// The JSON tree cuts deep, wide and long values, and escapes content.
func TestExtract159_JSONTree(t *testing.T) {
	deep := strings.Repeat(`{"a":`, 9) + `1` + strings.Repeat(`}`, 9)
	out := string(jsonTree(deep, nil, true))
	if !strings.Contains(out, "ex-json-cut") || strings.Count(out, "ex-key") > 8 {
		t.Errorf("deep tree not cut: %s", out)
	}
	long := `{"k":"` + strings.Repeat("x", 500) + `","<img>":"<script>","list":[{"n":1},2]}`
	out = string(jsonTree(long, map[string]string{"k": "message"}, false))
	if strings.Contains(out, strings.Repeat("x", 300)) || strings.Contains(out, "<img>") || strings.Contains(out, "<script>") {
		t.Errorf("long or unsafe value kept: %s", out)
	}
	if !strings.Contains(out, "ex-key-message") || strings.Contains(out, "<button") {
		t.Errorf("read-only tree: %s", out)
	}
	if out := string(jsonTree(long, nil, true)); !strings.Contains(out, `data-path="list.0.n"`) || !strings.Contains(out, "<button") {
		t.Errorf("clickable tree: %s", out)
	}
	// A long array is cut like an object with too many keys.
	var items []string
	for i := 0; i < 10000; i++ {
		items = append(items, "1")
	}
	wide := `{"list":[` + strings.Join(items, ",") + `],"after":"x"}`
	out = string(jsonTree(wide, nil, true))
	if len(out) > 16<<10 || strings.Count(out, "more items, cut") != 1 || !strings.HasSuffix(out, "}") {
		t.Errorf("wide array: %d bytes, %d cut notes", len(out), strings.Count(out, "more items, cut"))
	}
	nested := `{"list":[[` + strings.Join(items, ",") + `],[` + strings.Join(items, ",") + `]]}`
	if out := string(jsonTree(nested, nil, true)); len(out) > 16<<10 {
		t.Errorf("nested arrays: %d bytes", len(out))
	}
	if out := string(jsonTree("not json", nil, true)); out != "" {
		t.Errorf("tree of a bad line = %q", out)
	}
}
