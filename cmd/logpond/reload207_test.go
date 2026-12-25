package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/retention"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
	"github.com/dokku/logpond/internal/ui"
)

// #207: a reload applies retention.* to the running evaluator, rebuilds
// the archive backend when its settings change, and can be a dry run.

type reload207 struct {
	dir, path string
	r         *reloader
	eval      *retention.Evaluator
	mgr       *retention.Manager
	uiSrv     *ui.Server
	live      *archive.Live
	cat       *catalog.Catalog
	cancelRun context.CancelFunc
}

func setup207(t *testing.T, extra string) *reload207 {
	t.Helper()
	dir := t.TempDir()
	h := &reload207{dir: dir, path: filepath.Join(dir, "logpond.yaml")}
	promote154WriteConfig(t, h.path, dir, extra)
	cfg, err := config.Load(h.path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	h.cat, err = catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.cat.Close() })
	logger := slog.New(slog.DiscardHandler)
	lock := archive.NewInvocationLock()
	be, err := buildArchiveBackend(ctx, cfg, logger, nil, lock)
	if err != nil {
		t.Fatal(err)
	}
	h.live = archive.NewLive(be)
	h.mgr, h.eval, err = buildRetention(ctx, cfg, h.path, h.cat, h.live, nil, logger)
	if err != nil {
		t.Fatal(err)
	}
	h.uiSrv, err = ui.New(ui.Options{Logger: logger, RetentionPolicy: h.mgr, Archive: describeArchive(cfg, be)})
	if err != nil {
		t.Fatal(err)
	}
	h.r = newReloader(h.path, cfg, nil, logger)
	runCtx, cancel := context.WithCancel(ctx)
	h.cancelRun = cancel
	h.r.runCtx = runCtx
	h.r.retention = h.mgr
	wireArchive(h.r, h.live, lock, nil, h.uiSrv)
	t.Cleanup(func() {
		cancel()
		h.r.probes.Wait()
	})
	return h
}

func (h *reload207) write(t *testing.T, extra string) {
	t.Helper()
	promote154WriteConfig(t, h.path, h.dir, extra)
}

func (h *reload207) reload(t *testing.T) []string {
	t.Helper()
	changed, _, err := h.r.Reload(context.Background(), false)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	return changed
}

func TestReload_RetentionPolicyApplies(t *testing.T) {
	h := setup207(t, "retention:\n  max_size: 10GB\n")
	start := time.Now().UTC().Add(-72 * time.Hour)
	for i, id := range []string{"s0", "s1"} {
		p := filepath.Join(h.dir, id+".parquet")
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		st := start.Add(time.Duration(i) * time.Hour)
		if err := h.cat.InsertSegment(context.Background(), catalog.Segment{
			ID: id, State: catalog.StateSealed, TimeStart: st, TimeEnd: st.Add(time.Hour), RowCount: 1, SizeBytes: 1000,
			LocalPath: sql.NullString{String: p, Valid: true}, SealedAt: sql.NullTime{Time: st.Add(2 * time.Hour), Valid: true}, CreatedAt: st,
		}); err != nil {
			t.Fatal(err)
		}
	}

	h.write(t, "retention:\n  max_size: 1KB\n  archive_before_delete: false\n  evaluation_interval: 1m\n")
	changed := h.reload(t)
	for _, k := range []string{"retention.max_size", "retention.archive_before_delete", "retention.evaluation_interval"} {
		if !slices.Contains(changed, k) {
			t.Errorf("changed_fields %v lacks %s", changed, k)
		}
	}
	want, _ := config.ParseSize("1KB")
	if p := h.eval.Policy(); p.MaxSize != want || p.Interval != time.Minute || p.ArchiveBeforeDelete {
		t.Fatalf("policy = %+v", p)
	}
	if got := h.mgr.View().Field(retention.FieldMaxSize).Value; got != "1KB" {
		t.Fatalf("Admin max_size = %q", got)
	}
	res, err := h.eval.Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Actions) != 1 || res.Actions[0].SegmentID != "s0" || !res.Actions[0].Executed {
		t.Fatalf("next pass = %+v; want s0 deleted under the reloaded max_size", res.Actions)
	}

	h.write(t, "retention:\n  evaluation_interval: 1m\n")
	h.reload(t)
	if h.eval.Configured() {
		t.Fatal("clearing max_age and max_size left a policy")
	}

	before := h.eval.Policy()
	h.write(t, "retention:\n  max_size: lots\n")
	if _, _, err := h.r.Reload(context.Background(), false); err == nil {
		t.Fatal("invalid max_size reloaded")
	}
	if h.eval.Policy() != before || h.mgr.View().Field(retention.FieldMaxSize).Value != "" {
		t.Fatal("a failed reload changed the policy")
	}
}

// reloadScript logs "<mode> start|end <probe> <TAG>" to LOCK_LOG. A
// probe waits for PROBE_GATE and an invocation for GATE when set. Its
// retrieve --probe exits 64.
func reloadScript(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "archive.sh")
	body := `#!/usr/bin/env bash
mode="$1"; shift
probe=0
for a in "$@"; do if [ "$a" = "--probe" ]; then probe=1; fi; done
echo "$mode start $probe ${TAG:-}" >> "$LOCK_LOG"
if [ "$probe" = 1 ] && [ -n "${PROBE_GATE:-}" ]; then
  while [ ! -f "$PROBE_GATE" ]; do sleep 0.02; done
fi
if [ "$probe" = 0 ] && [ -n "${GATE:-}" ]; then
  while [ ! -f "$GATE" ]; do sleep 0.02; done
fi
echo "$mode end $probe ${TAG:-}" >> "$LOCK_LOG"
if [ "$probe" = 1 ] && [ "$mode" = retrieve ]; then exit 64; fi
exit 0
`
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

type scriptCfg struct {
	script, log, tag, timeout, gate, probeGate string
}

func (c scriptCfg) yaml() string {
	if c.timeout == "" {
		c.timeout = "10s"
	}
	s := "retention:\n  max_age: 30d\narchive:\n  backend: script\n  script:\n    path: " + c.script +
		"\n    timeout: " + c.timeout + "\n    env:\n      LOCK_LOG: " + c.log + "\n      TAG: " + c.tag + "\n"
	if c.gate != "" {
		s += "      GATE: " + c.gate + "\n"
	}
	if c.probeGate != "" {
		s += "      PROBE_GATE: " + c.probeGate + "\n"
	}
	return s
}

func logLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

func linesWith(lines []string, sub string) int {
	n := 0
	for _, l := range lines {
		if strings.Contains(l, sub) {
			n++
		}
	}
	return n
}

func waitLog(t *testing.T, path, sub string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for linesWith(logLines(t, path), sub) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("log %v never had %q", logLines(t, path), sub)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func scriptSetup(t *testing.T) (*reload207, scriptCfg) {
	t.Helper()
	tmp := t.TempDir()
	c := scriptCfg{script: reloadScript(t, tmp), log: filepath.Join(tmp, "script.log"), tag: "old"}
	return setup207(t, c.yaml()), c
}

// startArchive runs an Archive on be with a context that is never
// cancelled, like a job's, and returns its error channel.
func startArchive(t *testing.T, h *reload207, be archive.Backend, id string) <-chan error {
	t.Helper()
	// The manifest reads the file's zstd level from its footer (#162),
	// so the payload is a Parquet.
	p := filepath.Join(h.dir, segments.ParquetFilename(id))
	conn, err := duckdb.Open(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.DB().ExecContext(context.Background(), "COPY (SELECT 'payload-"+id+"' AS p) TO '"+p+"' (FORMAT PARQUET)")
	_ = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	sha, _, err := segments.ParquetSHA256(p)
	if err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() {
		now := time.Now().UTC()
		_, err := be.Archive(context.Background(), archive.SegmentRef{
			ID: id, TimeStart: now, TimeEnd: now.Add(time.Hour), RowCount: 1, SizeBytes: 1, ParquetPath: p, ParquetSHA256: sha,
		})
		errc <- err
	}()
	return errc
}

func TestReload_ScriptSettingsRebuildBackend(t *testing.T) {
	h, c := scriptSetup(t)
	old := h.live.Current()

	c.tag = "new"
	h.write(t, c.yaml())
	changed := h.reload(t)
	if !slices.Contains(changed, "archive.script.env") {
		t.Fatalf("changed_fields = %v", changed)
	}
	if h.live.Current() == old {
		t.Fatal("changing archive.script.env did not rebuild the backend")
	}
	h.r.probes.Wait()
	if n := linesWith(logLines(t, c.log), "start 1 new"); n != 3 {
		t.Fatalf("new backend's probe ran %d modes with the new env, want 3: %v", n, logLines(t, c.log))
	}
	if d := h.live.Current().CapabilityDetail(); d.Retrieve != "no" {
		t.Fatalf("after the probe retrieve = %q, want no", d.Retrieve)
	}

	rebuilt := h.live.Current()
	h.write(t, strings.Replace(c.yaml(), "max_age: 30d", "max_age: 20d", 1))
	h.reload(t)
	if h.live.Current() != rebuilt {
		t.Fatal("a reload that changed no archive key rebuilt the backend")
	}
}

func TestReload_ScriptProbeRunsInBackground(t *testing.T) {
	h, c := scriptSetup(t)
	gate := filepath.Join(h.dir, "probe-gate")
	c.tag, c.probeGate = "new", gate
	h.write(t, c.yaml())

	// The reload's own context is already cancelled; the probe runs on
	// the run context, after Reload returns.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := h.r.Reload(ctx, false); err != nil {
		t.Fatal(err)
	}
	waitLog(t, c.log, "archive start 1 new")
	if !h.live.Current().Capabilities().Retrieve {
		t.Fatal("before the probe finished, retrieve should read as available")
	}

	done := make(chan error, 1)
	go func() { _, _, err := h.r.Reload(context.Background(), false); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a running probe blocked a second reload")
	}

	if err := os.WriteFile(gate, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	h.r.probes.Wait()
	if h.live.Current().Capabilities().Retrieve {
		t.Fatal("after the probe, retrieve should read as unsupported")
	}
}

func TestReload_SharedLockAndNoProbeDeadline(t *testing.T) {
	tmp := t.TempDir()
	gate := filepath.Join(tmp, "gate")
	c := scriptCfg{script: reloadScript(t, tmp), log: filepath.Join(tmp, "script.log"), tag: "old", gate: gate}
	h := setup207(t, c.yaml())
	oldDone := startArchive(t, h, h.live.Current(), "seg-old")
	waitLog(t, c.log, "archive start 0 old")

	// The new script times out after 1s; the old invocation holds the
	// lock for 2s.
	c.tag, c.gate, c.timeout = "new", "", "1s"
	h.write(t, c.yaml())
	h.reload(t)
	newDone := startArchive(t, h, h.live.Current(), "seg-new")
	time.Sleep(time.Second)
	if n := linesWith(logLines(t, c.log), "new"); n != 0 {
		t.Fatalf("the new backend ran while the old one held the lock: %v", logLines(t, c.log))
	}
	time.Sleep(time.Second)
	if err := os.WriteFile(gate, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := <-oldDone; err != nil {
		t.Fatalf("old archive: %v", err)
	}
	if err := <-newDone; err != nil {
		t.Fatalf("new archive: %v", err)
	}
	h.r.probes.Wait()
	if d := h.live.Current().CapabilityDetail(); d.Retrieve != "no" {
		t.Fatalf("probe that waited past its own timeout for the lock recorded retrieve=%q, want a real result (no)", d.Retrieve)
	}
}

func TestReload_ShutdownDoesNotWaitForAJob(t *testing.T) {
	tmp := t.TempDir()
	gate := filepath.Join(tmp, "gate")
	c := scriptCfg{script: reloadScript(t, tmp), log: filepath.Join(tmp, "script.log"), tag: "old", gate: gate}
	h := setup207(t, c.yaml())
	oldDone := startArchive(t, h, h.live.Current(), "seg-old")
	t.Cleanup(func() {
		_ = os.WriteFile(gate, nil, 0o644)
		<-oldDone
	})
	waitLog(t, c.log, "archive start 0 old")

	c.tag, c.gate = "new", ""
	h.write(t, c.yaml())
	h.reload(t)
	h.cancelRun()
	waited := make(chan struct{})
	go func() {
		h.r.probes.Wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown's wait for the probe waited on a job's script")
	}
	if n := linesWith(logLines(t, c.log), "new"); n != 0 {
		t.Fatalf("a probe cancelled by shutdown ran the script: %v", logLines(t, c.log))
	}
}

func TestReload_NoProbeAfterShutdownBegan(t *testing.T) {
	h, c := scriptSetup(t)
	h.cancelRun()
	old := h.live.Current()
	c.tag = "new"
	h.write(t, c.yaml())
	h.reload(t)
	if h.live.Current() == old {
		t.Fatal("backend not swapped")
	}
	h.r.probes.Wait()
	if n := linesWith(logLines(t, c.log), "new"); n != 0 {
		t.Fatalf("a probe started after shutdown began: %v", logLines(t, c.log))
	}
}

func TestReload_SupersededProbeIsCancelled(t *testing.T) {
	tmp := t.TempDir()
	gate := filepath.Join(tmp, "gate")
	c := scriptCfg{script: reloadScript(t, tmp), log: filepath.Join(tmp, "script.log"), tag: "old", gate: gate}
	h := setup207(t, c.yaml())
	oldDone := startArchive(t, h, h.live.Current(), "seg-old")
	waitLog(t, c.log, "archive start 0 old")

	c.gate = ""
	c.tag = "v1"
	h.write(t, c.yaml())
	h.reload(t)
	c.tag = "v2"
	h.write(t, c.yaml())
	h.reload(t)
	if err := os.WriteFile(gate, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := <-oldDone; err != nil {
		t.Fatal(err)
	}
	h.r.probes.Wait()
	lines := logLines(t, c.log)
	if linesWith(lines, "v1") != 0 || linesWith(lines, "start 1 v2") != 3 {
		t.Fatalf("log %v: want no v1 probe and a full v2 probe", lines)
	}
}

func TestReload_BadArchiveConfigKeepsEverything(t *testing.T) {
	h, c := scriptSetup(t)
	old, oldCfg, oldPolicy := h.live.Current(), h.r.current, h.eval.Policy()
	c.script = filepath.Join(h.dir, "missing.sh")
	h.write(t, strings.Replace(c.yaml(), "max_age: 30d", "max_age: 5d", 1))
	_, _, err := h.r.Reload(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "rebuilding archive backend") {
		t.Fatalf("err = %v", err)
	}
	if h.live.Current() != old || h.r.current != oldCfg || h.eval.Policy() != oldPolicy {
		t.Fatal("a failed rebuild applied part of the reload")
	}
}

func s3Yaml(bucket string) string {
	return "retention:\n  max_age: 30d\narchive:\n  backend: s3\n  s3:\n    bucket: " + bucket +
		"\n    region: us-east-1\n    access_key_id: AKIAEXAMPLE\n    secret_access_key: secret\n    prefix: logs/\n"
}

func TestReload_S3SettingsRebuildBackend(t *testing.T) {
	h := setup207(t, s3Yaml("b1"))
	old := h.live.Current()
	h.write(t, s3Yaml("b2"))
	h.reload(t)
	if h.live.Current() == old {
		t.Fatal("changing archive.s3.bucket did not rebuild the backend")
	}
	if got := h.uiSrv.ArchiveInfo().Bucket; got != "b2" {
		t.Fatalf("Admin bucket = %q", got)
	}
	rebuilt := h.live.Current()
	h.write(t, s3Yaml(`""`))
	if _, _, err := h.r.Reload(context.Background(), false); err == nil {
		t.Fatal("empty bucket reloaded")
	}
	if h.live.Current() != rebuilt || h.uiSrv.ArchiveInfo().Bucket != "b2" {
		t.Fatal("a failed rebuild replaced the backend")
	}
}

func TestReload_EnvSetArchiveKeyWinsOverFile(t *testing.T) {
	t.Setenv("LOGPOND_ARCHIVE_S3_BUCKET", "from-env")
	h := setup207(t, s3Yaml("b1"))
	old := h.live.Current()
	h.write(t, s3Yaml("b2"))
	changed := h.reload(t)
	if slices.Contains(changed, "archive.s3.bucket") || h.live.Current() != old {
		t.Fatalf("an env-set bucket changed on reload: %v", changed)
	}
}

func serveReload(h *reload207, ctx context.Context, body string) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/admin/reload", strings.NewReader(body)).WithContext(ctx)
	h.r.HandleReload(rr, req)
	return rr
}

func TestHandleReload_DryRun(t *testing.T) {
	h, c := scriptSetup(t)
	rec := audit.New(audit.Options{Catalog: h.cat, Logger: slog.New(slog.DiscardHandler)})
	recCtx, stopRec := context.WithCancel(context.Background())
	recDone := make(chan struct{})
	go func() { rec.Run(recCtx); close(recDone) }()
	finish := func(body string) *httptest.ResponseRecorder {
		ctx, p := audit.Begin(context.Background(), "POST /api/admin/reload", audit.System)
		audit.Annotate(ctx, "config.reload", audit.Target{Type: "setting", Name: "config"}, nil)
		rr := serveReload(h, ctx, body)
		code := ""
		var e reloadErrResponse
		if json.Unmarshal(rr.Body.Bytes(), &e) == nil {
			code = e.Error.Code
		}
		rec.Finish(ctx, p, rr.Code, code)
		return rr
	}
	old, oldCfg, oldPolicy := h.live.Current(), h.r.current, h.eval.Policy()

	c.tag = "new"
	h.write(t, strings.Replace(c.yaml(), "max_age: 30d", "max_age: 30d\n  max_size: 5GB", 1))
	rr := finish(`{"dry_run": true}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("dry run status %d: %s", rr.Code, rr.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	changed, _ := resp["changed_fields"].([]any)
	if resp["reloaded"] != false || resp["dry_run"] != true || len(changed) != 2 || resp["warnings"] == nil {
		t.Fatalf("dry run response = %s", rr.Body.String())
	}
	if h.live.Current() != old || h.r.current != oldCfg || h.eval.Policy() != oldPolicy || h.mgr.View().Field(retention.FieldMaxSize).Value != "" {
		t.Fatal("a dry run applied the config")
	}
	h.r.probes.Wait()
	if n := len(logLines(t, c.log)); n != 0 {
		t.Fatalf("a dry run ran the script: %v", logLines(t, c.log))
	}

	if rr := finish(`{"dry_run":`); rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON status %d", rr.Code)
	}

	// A non-reloadable change: 422, still marked as a dry run.
	h.write(t, c.yaml()+"port: 9999\n")
	if rr := finish(`{"dry_run": true}`); rr.Code != http.StatusUnprocessableEntity {
		t.Fatalf("non-reloadable dry run status %d: %s", rr.Code, rr.Body.String())
	}
	// A config that cannot build the backend: the real reload's 500.
	bad := c
	bad.script = filepath.Join(h.dir, "missing.sh")
	h.write(t, bad.yaml())
	if rr := finish(`{"dry_run": true}`); rr.Code != http.StatusInternalServerError || !strings.Contains(rr.Body.String(), "rebuilding archive backend") {
		t.Fatalf("bad backend dry run: %d %s", rr.Code, rr.Body.String())
	}

	// An empty body reloads for real.
	h.write(t, strings.Replace(c.yaml(), "max_age: 30d", "max_age: 30d\n  max_size: 5GB", 1))
	rr = finish("")
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"reloaded":true`) || strings.Contains(rr.Body.String(), "dry_run") {
		t.Fatalf("real reload: %d %s", rr.Code, rr.Body.String())
	}
	if h.live.Current() == old || h.mgr.View().Field(retention.FieldMaxSize).Value != "5GB" {
		t.Fatal("the real reload did not apply")
	}

	stopRec()
	<-recDone
	events, err := h.cat.ListAuditEvents(context.Background(), catalog.AuditFilter{From: time.Now().Add(-time.Hour), To: time.Now().Add(time.Hour)}, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	var dryOK, dry422 bool
	for _, ev := range events {
		if !strings.Contains(ev.DetailsJSON, `"dry_run":true`) {
			continue
		}
		switch ev.Status {
		case http.StatusOK:
			dryOK = true
		case http.StatusUnprocessableEntity:
			dry422 = true
		}
	}
	if !dryOK || !dry422 {
		t.Fatalf("audit: dry run marked on success %v, on 422 %v; events %+v", dryOK, dry422, events)
	}
}

func TestReloadFromSignal_RecordsArchiveRebuild(t *testing.T) {
	h, c := scriptSetup(t)
	var events []audit.Event
	h.r.recordAudit = func(_ context.Context, ev audit.Event) { events = append(events, ev) }
	c.tag = "new"
	h.write(t, c.yaml())
	h.r.ReloadFromSignal(context.Background())
	if len(events) != 1 {
		t.Fatalf("%d audit events", len(events))
	}
	changed, _ := events[0].Details["changed_fields"].([]string)
	if events[0].Request != "SIGHUP" || !slices.Contains(changed, "archive.script.env") {
		t.Fatalf("event = %+v", events[0])
	}
}
