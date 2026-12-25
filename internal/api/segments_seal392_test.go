package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/segments"
)

// #392: POST /api/admin/segments/seal.

type fakeSealer struct {
	results []segments.SealResult
	err     error
	calls   int
}

func (f *fakeSealer) SealNow(_ context.Context, watch segments.SealWatch) ([]segments.SealResult, error) {
	f.calls++
	if f.err == nil && len(f.results) > 0 {
		var ids []string
		for _, r := range f.results {
			ids = append(ids, r.ID)
		}
		watch.Accepted(ids)
		watch.Ended(f.results, nil)
	}
	return f.results, f.err
}

// sealRows is the audit rows with action that are in the catalog now,
// without waiting for the failure writer.
func (e *auth157Env) sealRows(action string) []catalog.AuditEvent {
	e.t.Helper()
	var out []catalog.AuditEvent
	for _, r := range e.rec.Rows() {
		if r.Action == action {
			out = append(out, r)
		}
	}
	return out
}

func auditIDs(t *testing.T, r catalog.AuditEvent, key string) string {
	t.Helper()
	var d map[string]any
	if err := json.Unmarshal([]byte(r.DetailsJSON), &d); err != nil {
		t.Fatalf("details %q: %v", r.DetailsJSON, err)
	}
	return fmt.Sprint(d[key])
}

func sealedResult(id string, rows int64) segments.SealResult {
	start := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	return segments.SealResult{ID: id, Status: segments.SealStatusSealed, Segment: catalog.Segment{
		ID: id, State: catalog.StateSealed, RowCount: rows, TimeStart: start, TimeEnd: start.Add(30 * time.Minute),
		WindowStart: start, WindowEnd: start.Add(time.Hour),
		LocalPath: sql.NullString{String: "/data/segments/sealed/segment-" + id + ".parquet", Valid: true},
	}}
}

// adminWriteToken creates an admin API token that may write.
func (e *auth157Env) adminWriteToken(readOnly bool) string {
	e.t.Helper()
	e.clearMustChange("admin")
	admin := e.auth157SignIn("admin", auth157AdminPW)
	body := `{"name":"seal","read_only":false}`
	if readOnly {
		body = `{"name":"seal-ro","read_only":true}`
	}
	st, resp, _ := e.do(auth157Req{method: "POST", path: "/api/account/tokens", body: body, cookie: admin})
	if st != 201 {
		e.t.Fatalf("create token = %d %s", st, resp)
	}
	var tok TokenDTO
	_ = json.Unmarshal([]byte(resp), &tok)
	return tok.Token
}

func TestSealSegments392_AdminTokenSealsAndIsAudited(t *testing.T) {
	e := auth157NewServer(t, nil)
	fake := &fakeSealer{results: []segments.SealResult{sealedResult("202605121400", 42)}}
	e.srv.sealer = fake
	tok := e.adminWriteToken(false)

	st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok})
	if st != 200 {
		t.Fatalf("seal with an admin token = %d %s", st, body)
	}
	var out sealResponse
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Segments) != 1 || out.Segments[0].ID != "202605121400" || out.Segments[0].Status != "sealed" ||
		out.Segments[0].Segment == nil || out.Segments[0].Segment.RowCount != 42 || out.Segments[0].Error != nil {
		t.Fatalf("response = %s", body)
	}
	e.rec.Flush()
	found := false
	for _, r := range e.rec.Rows() {
		if r.Action == "segment.seal" {
			found = true
			if r.Outcome != "success" || r.TokenName != "seal" || !strings.Contains(r.DetailsJSON, "202605121400") {
				t.Errorf("audit event = %+v", r)
			}
		}
	}
	if !found {
		t.Fatal("no segment.seal audit event")
	}
}

func TestSealSegments392_ReadOnlyTokenAndAnonymousRefused(t *testing.T) {
	e := auth157NewServer(t, nil)
	fake := &fakeSealer{}
	e.srv.sealer = fake
	ro := e.adminWriteToken(true)
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: ro}); st != 403 || auth157Code(body) != "forbidden" {
		t.Errorf("read-only token = %d %s", st, body)
	}
	if st, _, _ := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal"}); st != 401 {
		t.Errorf("anonymous = %d", st)
	}
	if fake.calls != 0 {
		t.Errorf("SealNow ran %d times for refused requests", fake.calls)
	}
}

func TestSealSegments392_Answers(t *testing.T) {
	e := auth157NewServer(t, nil)
	tok := e.adminWriteToken(false)
	post := func() (int, string) {
		st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok})
		return st, body
	}

	e.srv.sealer = &fakeSealer{}
	if st, body := post(); st != 200 || !strings.Contains(body, `"segments":[]`) || !strings.Contains(body, "no open segment to seal") {
		t.Errorf("nothing open = %d %s", st, body)
	}

	e.srv.sealer = &fakeSealer{results: []segments.SealResult{
		sealedResult("202605121300", 1),
		{ID: "202605121400", Status: segments.SealStatusFailed, Err: errors.New("sealing segment 202605121400 failed: export broke")},
	}}
	st, body := post()
	if st != 500 || auth157Code(body) != "seal_failed" || !strings.Contains(body, "export broke") || !strings.Contains(body, `"202605121300"`) {
		t.Errorf("a failed seal = %d %s", st, body)
	}

	e.srv.sealer = &fakeSealer{results: []segments.SealResult{{ID: "202605121400", Status: segments.SealStatusEmpty}}}
	if st, body := post(); st != 200 || !strings.Contains(body, `"status":"empty"`) {
		t.Errorf("an empty segment = %d %s", st, body)
	}

	e.srv.sealer = &fakeSealer{err: segments.ErrManagerClosing}
	if st, body := post(); st != 503 || auth157Code(body) != "shutting_down" {
		t.Errorf("shutting down = %d %s", st, body)
	}

	e.srv.sealer = nil
	if st, _ := post(); st != 503 {
		t.Errorf("no sealer = %d", st)
	}

	e.rec.Flush()
	var failures int
	for _, r := range e.rec.Rows() {
		if r.Action == "segment.seal" && r.Outcome == "failure" {
			failures++
		}
	}
	if failures == 0 {
		t.Error("a failed seal was not audited as a failure")
	}
}

// blockingSealer waits for the request's context to end.
type blockingSealer struct{}

func (blockingSealer) SealNow(ctx context.Context, _ segments.SealWatch) ([]segments.SealResult, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestSealSegments392_ClientGone: a client that goes away while the
// seals run gets 499 client_closed.
func TestSealSegments392_ClientGone(t *testing.T) {
	s := &Server{sealer: blockingSealer{}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("POST", "/api/admin/segments/seal", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	s.handleSealSegments(rec, req)
	if rec.Code != 499 || auth157Code(rec.Body.String()) != "client_closed" {
		t.Fatalf("client gone = %d %s", rec.Code, rec.Body.String())
	}
}

// newSealManager392 is a real segment manager with one open segment and
// no seal loop running.
func newSealManager392(t *testing.T) *segments.Manager {
	t.Helper()
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	return newSealManagerAt392(t, &now, nil)
}

// newSealManagerAt392 is newSealManager392 with its clock at *now and an
// observer of its seals.
func newSealManagerAt392(t *testing.T, now *time.Time, obs segments.SealObserver) *segments.Manager {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return *now }, SealObserver: obs,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: *now, Source: "default", Attributes: map[string]any{}, Raw: "a"}}); err != nil {
		t.Fatal(err)
	}
	return mgr
}

// TestSealSegments392_AcrossShutdown: a request waiting when the
// manager closes, and one after the seal loop has stopped, both get
// 503 shutting_down.
func TestSealSegments392_AcrossShutdown(t *testing.T) {
	e := auth157NewServer(t, nil)
	tok := e.adminWriteToken(false)
	type answer struct {
		st   int
		body string
	}

	mgr := newSealManager392(t)
	e.srv.sealer = mgr
	ch := make(chan answer, 1)
	go func() {
		st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok})
		ch <- answer{st, body}
	}()
	// No seal loop runs, so the request waits until Close ends it (or,
	// if Close comes first, is refused: the same answer).
	time.Sleep(200 * time.Millisecond)
	_ = mgr.Close()
	select {
	case a := <-ch:
		if a.st != 503 || auth157Code(a.body) != "shutting_down" {
			t.Errorf("waiting across Close = %d %s", a.st, a.body)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the request did not end when the manager closed")
	}

	mgr2 := newSealManager392(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr2.RunSealLoop(ctx, time.Hour)
	}()
	cancel()
	<-done
	e.srv.sealer = mgr2
	if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok}); st != 503 || auth157Code(body) != "shutting_down" {
		t.Errorf("after the seal loop stopped = %d %s", st, body)
	}
}

// TestSealSegments392_AuditPartialFailure: a call that seals one segment
// and fails on another is recorded with both ids and the caller, and so
// is each repeat, at once and unmerged.
func TestSealSegments392_AuditPartialFailure(t *testing.T) {
	e := auth157NewServer(t, nil)
	tok := e.adminWriteToken(false)
	failed := segments.SealResult{ID: "202605121400", Status: segments.SealStatusFailed, Err: errors.New("export broke " + strings.Repeat("x", 10000))}
	const calls = 130 // more than the failure cap of 120 rows a minute
	for i := range calls {
		e.srv.sealer = &fakeSealer{results: []segments.SealResult{sealedResult(fmt.Sprintf("20260512%04d", i), 1), failed}}
		if st, body, _ := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok}); st != 500 {
			t.Fatalf("call %d = %d %s", i, st, body)
		}
	}
	asked, rows := e.sealRows("segment.seal_requested"), e.sealRows("segment.seal")
	if len(asked) != calls || len(rows) != calls {
		t.Fatalf("%d requested and %d outcome entries for %d calls", len(asked), len(rows), calls)
	}
	for i, r := range rows {
		id := fmt.Sprintf("20260512%04d", i)
		if r.TokenName != "seal" || r.ActorName != "admin" || r.Outcome != "failure" || r.Status != 500 || r.ErrorCode != "seal_failed" || r.RepeatCount != 1 {
			t.Fatalf("outcome entry %d = %+v", i, r)
		}
		if auditIDs(t, r, "sealed") != "["+id+"]" || auditIDs(t, r, "failed") != "[202605121400]" || !strings.Contains(auditIDs(t, r, "error"), "export broke") {
			t.Fatalf("outcome entry %d details = %s", i, r.DetailsJSON)
		}
		if a := asked[i]; a.TokenName != "seal" || a.Outcome != "success" || auditIDs(t, a, "requested") != "["+id+" 202605121400]" {
			t.Fatalf("requested entry %d = %+v", i, a)
		}
	}
	e.rec.Flush()
	if n := len(e.sealRows("segment.seal")); n != calls {
		t.Errorf("%d outcome entries after a flush, want %d: the request's own entry is a duplicate", n, calls)
	}
}

// TestSealSegments392_AuditClientGone: the seals of a caller that hung up
// are recorded with their outcome and the caller when they end.
func TestSealSegments392_AuditClientGone(t *testing.T) {
	e := auth157NewServer(t, nil)
	tok := e.adminWriteToken(false)
	mgr := newSealManager392(t)
	e.srv.sealer = mgr

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", e.ts.URL+"/api/admin/segments/seal", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	waitUntil392(t, "the requested entry", func() bool { return len(e.sealRows("segment.seal_requested")) == 1 })
	if a := e.sealRows("segment.seal_requested")[0]; a.TokenName != "seal" || auditIDs(t, a, "requested") != "[202605121400]" {
		t.Errorf("requested entry = %+v", a)
	}
	cancel()
	<-gone
	// Close waits for the handler, so the hang-up has been handled.
	e.ts.Close()
	if n := len(e.sealRows("segment.seal")); n != 0 {
		t.Fatalf("%d outcome entries before the seal ran", n)
	}
	if _, err := mgr.SealOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	rows := e.sealRows("segment.seal")
	if len(rows) != 1 || rows[0].TokenName != "seal" || rows[0].Outcome != "success" || auditIDs(t, rows[0], "sealed") != "[202605121400]" {
		t.Fatalf("outcome entries after the caller hung up = %+v", rows)
	}
}

type sealObserver392 func()

func (f sealObserver392) ObserveSeal(bool, time.Duration) { f() }

// TestSealSegments392_AuditShutdown: a call that shutdown ends is
// recorded before the seal loop returns, with the segments it had
// sealed, though the failure writer has stopped by then.
func TestSealSegments392_AuditShutdown(t *testing.T) {
	e := auth157NewServer(t, nil)
	tok := e.adminWriteToken(false)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	// Shutdown begins as the first of two seals commits.
	mgr := newSealManagerAt392(t, &now, sealObserver392(stop))
	now = now.Add(30 * time.Minute)
	if err := mgr.Flush(ctx, []ingest.Event{{Timestamp: now, Source: "default", Attributes: map[string]any{}, Raw: "b"}}); err != nil {
		t.Fatal(err)
	}
	e.srv.sealer = mgr
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunSealLoop(ctx, time.Hour)
	}()
	var st int
	var body string
	waitUntil392(t, "the seal loop to take the call", func() bool {
		st, body, _ = e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok})
		return len(e.sealRows("segment.seal_requested")) > 0
	})
	if st != 503 || auth157Code(body) != "shutting_down" {
		t.Fatalf("across shutdown = %d %s", st, body)
	}
	<-loopDone
	rows := e.sealRows("segment.seal")
	if len(rows) != 1 || rows[0].TokenName != "seal" || rows[0].Outcome != "failure" || rows[0].Status != 503 || rows[0].ErrorCode != "shutting_down" ||
		auditIDs(t, rows[0], "sealed") != "[202605121400]" || auditIDs(t, rows[0], "failed") != "[202605121500]" {
		t.Fatalf("outcome entries after shutdown = %+v", rows)
	}
}

func waitUntil392(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// TestSealSegments392_Busy: over the cap of unfinished calls the answer
// is 429 seal_busy with Retry-After.
func TestSealSegments392_Busy(t *testing.T) {
	e := auth157NewServer(t, nil)
	tok := e.adminWriteToken(false)
	e.srv.sealer = &fakeSealer{err: segments.ErrTooManySealCalls}
	st, body, h := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok})
	if st != 429 || auth157Code(body) != "seal_busy" || h.Get("Retry-After") != "30" {
		t.Errorf("over the cap = %d %s, Retry-After %q", st, body, h.Get("Retry-After"))
	}
}

// TestSealSegments392_CrossOriginWithSignInOff: with sign-in off a
// request another website makes through a browser is refused, and one
// from this site, curl or the command is not. A server with no auth
// service at all is checked too.
func TestSealSegments392_CrossOriginWithSignInOff(t *testing.T) {
	off := auth157NewServer(t, func(a *config.Auth) {
		a.Enabled = false
		a.BootstrapAdmin = ""
		a.AllowedHosts = []string{"logpond.test"}
	})
	bare := New(Options{Extractors: map[string]*ingest.Extractor{}, Catalog: off.cat})
	for name, srv := range map[string]*Server{"sign-in off": off.srv, "no auth service": bare} {
		for _, c := range []struct {
			name    string
			headers map[string]string
			want    int
		}{
			{"cross-site fetch metadata", map[string]string{"Sec-Fetch-Site": "cross-site"}, 403},
			{"another subdomain", map[string]string{"Sec-Fetch-Site": "same-site"}, 403},
			{"foreign Origin over plain HTTP", map[string]string{"Origin": "http://evil.example"}, 403},
			{"opaque Origin", map[string]string{"Origin": "null"}, 403},
			{"same Origin", map[string]string{"Origin": "http://logpond.test"}, 200},
			{"same-origin fetch metadata", map[string]string{"Sec-Fetch-Site": "same-origin"}, 200},
			{"curl or the command", nil, 200},
		} {
			fake := &fakeSealer{}
			srv.sealer = fake
			req := httptest.NewRequest("POST", "http://logpond.test/api/admin/segments/seal", nil)
			for k, v := range c.headers {
				req.Header.Set(k, v)
			}
			rr := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rr, req)
			if rr.Code != c.want || (c.want == 403 && (auth157Code(rr.Body.String()) != "cross_origin" || fake.calls != 0)) {
				t.Errorf("%s, %s = %d %s after %d seals, want %d", name, c.name, rr.Code, rr.Body.String(), fake.calls, c.want)
			}
		}
	}
}

// TestSealSegments415_Budget: over the budget for calls that seal
// nothing the answer is 429 seal_busy with the time until the next one,
// and the refusals are merged in the audit log.
func TestSealSegments415_Budget(t *testing.T) {
	e := auth157NewServer(t, nil)
	tok := e.adminWriteToken(false)
	e.srv.sealer = &fakeSealer{err: &segments.SealBudgetError{RetryAfter: 12*time.Second + time.Millisecond}}
	for range 20 {
		st, body, h := e.do(auth157Req{method: "POST", path: "/api/admin/segments/seal", token: tok})
		if st != 429 || auth157Code(body) != "seal_busy" || h.Get("Retry-After") != "13" || !strings.Contains(body, "13 seconds") {
			t.Fatalf("over the budget = %d %s, Retry-After %q", st, body, h.Get("Retry-After"))
		}
	}
	e.rec.Flush()
	if n := len(e.sealRows("segment.seal")); n < 1 || n > 4 {
		t.Errorf("%d audit entries for 20 refused calls, want them merged", n)
	}
}

// TestSealSegments415_AuditTimes: the outcome's entry is never earlier
// than the request's, though the clock went back in between.
func TestSealSegments415_AuditTimes(t *testing.T) {
	e := auth157NewServer(t, nil)
	now := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	s := &Server{audit: audit.New(audit.Options{Catalog: e.cat, Now: func() time.Time { return now }})}
	watch := s.auditSeal(context.Background())
	watch.Accepted([]string{"202605121400"})
	now = now.Add(-time.Hour)
	watch.Ended([]segments.SealResult{sealedResult("202605121400", 1)}, nil)
	asked, ended := e.sealRows("segment.seal_requested"), e.sealRows("segment.seal")
	if len(asked) != 1 || len(ended) != 1 || ended[0].At.Before(asked[0].At) || ended[0].ID < asked[0].ID {
		t.Errorf("requested %+v, outcome %+v; want the request first", asked, ended)
	}
}

// TestSealSegments415_CallerShares: with sign-in off two addresses are
// two callers for the budget, and two requests of one address are one.
func TestSealSegments415_CallerShares(t *testing.T) {
	off := auth157NewServer(t, func(a *config.Auth) { a.Enabled = false; a.BootstrapAdmin = "" })
	fake := &callerSealer{}
	off.srv.sealer = fake
	for _, addr := range []string{"203.0.113.7:1000", "203.0.113.7:2000", "203.0.113.8:1000"} {
		req := httptest.NewRequest("POST", "http://logpond.test/api/admin/segments/seal", nil)
		req.RemoteAddr = addr
		off.srv.Handler().ServeHTTP(httptest.NewRecorder(), req)
	}
	if c := fake.callers; len(c) != 3 || c[0] == "" || c[0] != c[1] || c[0] == c[2] {
		t.Errorf("callers = %q, want one per address", c)
	}
}

type callerSealer struct{ callers []string }

func (f *callerSealer) SealNow(_ context.Context, w segments.SealWatch) ([]segments.SealResult, error) {
	f.callers = append(f.callers, w.Caller)
	return nil, nil
}
