package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/segments"
)

// #392: `logpond seal` against a running server with a real segment
// manager and seal loop.
func TestSealCommand_SealsTheOpenSegment(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB", Catalog: cat})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunSealLoop(ctx, time.Hour)
	}()
	t.Cleanup(func() { cancel(); <-loopDone })

	buf := ingest.NewBuffer(1 << 20)
	m := metrics.New(metrics.Options{FillRatio: buf.FillRatio})
	srv := api.New(api.Options{Buffer: buf, Metrics: m, Extractors: map[string]*ingest.Extractor{}, Catalog: cat, Sealer: mgr})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	var out, errOut bytes.Buffer
	if err := runSeal([]string{"-url", ts.URL}, nil, &out, &errOut); err != nil {
		t.Fatalf("seal with nothing open: %v", err)
	}
	if !strings.Contains(out.String(), "no open segment to seal") {
		t.Fatalf("output with nothing open = %q", out.String())
	}

	now := time.Now().UTC()
	evs := []ingest.Event{
		{Timestamp: now, Source: "default", Level: "info", Attributes: map[string]any{}, Raw: "a"},
		{Timestamp: now, Source: "default", Level: "info", Attributes: map[string]any{}, Raw: "b"},
	}
	if err := mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	id := mgr.CurrentSegmentID()
	out.Reset()
	t.Setenv("LOGPOND_URL", ts.URL)
	if err := runSeal(nil, nil, &out, &errOut); err != nil {
		t.Fatalf("seal: %v (stderr %q)", err, errOut.String())
	}
	if !strings.Contains(out.String(), "sealed "+id+": 2 events") || !strings.Contains(out.String(), "sealed 1 segment(s)") {
		t.Fatalf("output = %q", out.String())
	}
	if row, err := cat.GetSegment(ctx, id); err != nil || row.State != catalog.StateSealed {
		t.Fatalf("catalog row of %s: %+v err=%v, want sealed", id, row, err)
	}
}

func TestSealCommand_ErrorsAndArgs(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer lp_test" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":"unauthorized","message":"sign in or send an API token"}}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"seal_failed","message":"sealing segment 202605121400 failed: boom","details":{"segments":[{"id":"202605121400","status":"failed","segment":null,"error":"sealing segment 202605121400 failed: boom"}]}}}`))
	}))
	defer ts.Close()

	var out, errOut bytes.Buffer
	err := runSeal([]string{"-url", ts.URL}, nil, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "401 unauthorized") {
		t.Fatalf("without a token = %v", err)
	}
	t.Setenv("LOGPOND_API_TOKEN", "lp_test")
	out.Reset()
	err = runSeal([]string{"-url", ts.URL}, nil, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "seal_failed") || !strings.Contains(out.String(), "failed 202605121400: sealing segment 202605121400 failed: boom") {
		t.Fatalf("a failed seal = %v, output %q", err, out.String())
	}
	var ee *exitError
	if err := runSeal([]string{"extra"}, nil, &out, &errOut); !errors.As(err, &ee) || ee.code != 2 {
		t.Fatalf("an extra argument = %v, want exit 2", err)
	}
}

// TestSealCommand_DefaultURLFromConfig: with no -url or LOGPOND_URL the
// command finds the server as the server's own config does: the config
// file's port and listen address, LOGPOND_PORT, then Dokku's PORT.
func TestSealCommand_DefaultURLFromConfig(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"segments":[],"message":"no open segment to seal"}`))
	}))
	defer ts.Close()
	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	port := u.Port()
	t.Setenv("LOGPOND_URL", "")
	for _, k := range []string{"LOGPOND_PORT", "PORT", "LOGPOND_LISTEN_ADDRESS"} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
	run := func(name string) {
		t.Helper()
		var out, errOut bytes.Buffer
		if err := runSeal(nil, nil, &out, &errOut); err != nil || !strings.Contains(out.String(), "no open segment to seal") {
			t.Fatalf("%s: %v, output %q", name, err, out.String())
		}
	}

	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgPath, []byte("listen_address: 127.0.0.1\nport: "+port+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LOGPOND_CONFIG", cfgPath)
	run("the config file's port")

	t.Setenv("LOGPOND_CONFIG", filepath.Join(t.TempDir(), "missing.yaml"))
	t.Setenv("PORT", port)
	run("Dokku's PORT")

	t.Setenv("PORT", "1")
	t.Setenv("LOGPOND_PORT", port)
	run("LOGPOND_PORT over PORT")
}

// sealServer answers every request with status and body, and passes the
// request to check.
func sealServer(t *testing.T, status int, body string, check func(*http.Request)) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if check != nil {
			check(r)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(ts.Close)
	return ts
}

// TestSealCommand_TokenFile: -token-file takes the token from a file or
// standard input, over the environment, and no error repeats it.
func TestSealCommand_TokenFile(t *testing.T) {
	var got string
	ts := sealServer(t, 200, `{"segments":[],"message":"none"}`, func(r *http.Request) { got = r.Header.Get("Authorization") })
	t.Setenv("LOGPOND_API_TOKEN", "lp_env")
	path := filepath.Join(t.TempDir(), "token")
	write := func(s string) {
		if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	run := func(stdin string, args ...string) error {
		got = ""
		var out, errOut bytes.Buffer
		return runSeal(append([]string{"-url", ts.URL}, args...), strings.NewReader(stdin), &out, &errOut)
	}

	write("lp_file\n")
	for _, c := range []struct {
		want, stdin string
		args        []string
	}{
		{"Bearer lp_env", "", nil},
		{"Bearer lp_file", "", []string{"-token-file", path}},
		{"Bearer lp_stdin", "lp_stdin\n", []string{"-token-file", "-"}},
	} {
		if err := run(c.stdin, c.args...); err != nil || got != c.want {
			t.Errorf("args %v sent %q, %v; want %q", c.args, got, err, c.want)
		}
	}
	for name, content := range map[string]string{"empty": "\n", "two lines": "lp_secret\nlp_other\n", "too long": "lp_secret" + strings.Repeat("x", 5000)} {
		write(content)
		if err := run("", "-token-file", path); err == nil || got != "" || strings.Contains(err.Error(), "lp_") {
			t.Errorf("a file that is %s: %v, sent %q", name, err, got)
		}
	}
	if err := run("", "-token-file", path+".missing"); err == nil || got != "" {
		t.Errorf("a missing file: %v, sent %q", err, got)
	}
}

// TestSealCommand_NoRedirect: a redirect is an error, and the request
// and its token go nowhere else.
func TestSealCommand_NoRedirect(t *testing.T) {
	t.Setenv("LOGPOND_API_TOKEN", "lp_test")
	hits := 0
	target := sealServer(t, 200, `{"segments":[],"message":"none"}`, func(*http.Request) { hits++ })
	ts := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusTemporaryRedirect))
	defer ts.Close()
	var out, errOut bytes.Buffer
	err := runSeal([]string{"-url", ts.URL}, nil, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "307") || !strings.Contains(err.Error(), "redirects are not followed") || hits != 0 {
		t.Fatalf("a redirect = %v, %d requests to its target", err, hits)
	}
}

// TestSealCommand_Proxy: with the URL from the server's own config the
// environment's proxy is not used; with -url it is. The command runs in
// a child process, because net/http reads the variables once. 192.0.2.1
// is a documentation address that nothing answers on.
func TestSealCommand_Proxy(t *testing.T) {
	if os.Getenv("SEAL_PROXY_CHILD") != "" {
		args := []string{"-timeout", "1s"}
		if u := os.Getenv("SEAL_PROXY_URL"); u != "" {
			args = append(args, "-url", u)
		}
		_ = runSeal(args, nil, io.Discard, io.Discard)
		return
	}
	var hits atomic.Int32
	proxy := sealServer(t, 200, `{"segments":[],"message":"none"}`, func(*http.Request) { hits.Add(1) })
	child := func(env ...string) int32 {
		hits.Store(0)
		cmd := exec.Command(os.Args[0], "-test.run=^TestSealCommand_Proxy$")
		cmd.Env = append(os.Environ(), append(env, "SEAL_PROXY_CHILD=1", "HTTP_PROXY="+proxy.URL, "http_proxy="+proxy.URL,
			"NO_PROXY=", "no_proxy=", "LOGPOND_URL=", "PORT=8080", "LOGPOND_API_TOKEN=lp_test")...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("child: %v\n%s", err, out)
		}
		return hits.Load()
	}
	if n := child("LOGPOND_LISTEN_ADDRESS=192.0.2.1", "LOGPOND_CONFIG="+filepath.Join(t.TempDir(), "none.yaml")); n != 0 {
		t.Errorf("the proxy got %d requests for the server's own address, token included", n)
	}
	if n := child("SEAL_PROXY_URL=http://192.0.2.1:8080"); n != 1 {
		t.Errorf("the proxy got %d requests for -url, want 1", n)
	}
}

// TestSealCommand_URLSecretsNotPrinted: an error names the server without
// the URL's user, password or query.
func TestSealCommand_URLSecretsNotPrinted(t *testing.T) {
	ts := sealServer(t, 502, "bad gateway", nil)
	host := strings.TrimPrefix(ts.URL, "http://")
	closed := httptest.NewServer(nil)
	closedHost := strings.TrimPrefix(closed.URL, "http://")
	closed.Close()
	for _, u := range []string{
		"http://usersecret:passsecret@" + host,
		"http://usersecret:passsecret@" + closedHost,
		"http://usersecret:passsecret@" + host + "/%zz",
	} {
		var out, errOut bytes.Buffer
		err := runSeal([]string{"-url", u}, nil, &out, &errOut)
		if err == nil || strings.Contains(err.Error()+out.String()+errOut.String(), "secret") {
			t.Errorf("error = %v, want one without the URL's secrets", err)
		}
	}
	var out, errOut bytes.Buffer
	if err := runSeal([]string{"-url", "http://usersecret:passsecret@" + host}, nil, &out, &errOut); !strings.Contains(err.Error(), "from "+ts.URL+"/api/admin/segments/seal") {
		t.Errorf("error = %v, want it to name the server", err)
	}
}

// TestSealCommand_ServerTextEscaped: control and invisible characters in
// anything the server sends reach the terminal escaped.
func TestSealCommand_ServerTextEscaped(t *testing.T) {
	const evil = `\u001b[2J\u001b]52;c;eA==\u0007\r\n\u009b1m\u202e\udb40\udc41é`
	raw := func(s string) bool {
		return strings.ContainsAny(strings.TrimRight(s, "\n"), "\x1b\x07\r\u009b\u202e\U000e0041")
	}
	res := `"segments":[{"id":"1` + evil + `","status":"sealed","segment":{"local_path":"/p` + evil + `"}},` +
		`{"id":"2` + evil + `","status":"empty"},{"id":"3` + evil + `","status":"failed","error":"` + evil + `"},{"id":"4","status":"x` + evil + `"}]`
	okBody := `{` + res + `,"message":"done` + evil + `"}`
	failBody := `{"error":{"code":"c` + evil + `","message":"m` + evil + `","details":{` + res + `}}}`
	// The same with the characters themselves: JSON allows all but the
	// ones under 0x20 raw.
	rawBody := "{\"segments\":[],\"message\":\"\u009b1m\u202e\U000e0041é\"}"
	for _, c := range []struct {
		status int
		body   string
		args   []string
	}{{200, okBody, nil}, {500, failBody, nil}, {200, rawBody, nil}, {200, rawBody, []string{"-json"}}, {502, "\x1b[2Jproxy", []string{"-json"}}} {
		ts := sealServer(t, c.status, c.body, nil)
		var out, errOut bytes.Buffer
		err := runSeal(append([]string{"-url", ts.URL}, c.args...), nil, &out, &errOut)
		text := out.String()
		if err != nil {
			text += err.Error()
		}
		if raw(text) {
			t.Errorf("%d %q printed raw: %q", c.status, c.args, text)
		}
		if c.args == nil && c.body != rawBody && strings.Count(out.String(), "\n") > 5 {
			t.Errorf("%d: a line break from the server was printed: %q", c.status, out.String())
		}
		if c.body == rawBody && c.args != nil {
			var got, want any
			if json.Unmarshal(out.Bytes(), &got) != nil || json.Unmarshal([]byte(rawBody), &want) != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("-json changed the document: %q", out.String())
			}
		}
		if c.body != rawBody && c.status == 200 && !strings.Contains(out.String(), `\x1b[2J`) {
			t.Errorf("the text was dropped, not escaped: %q", out.String())
		}
	}
}
