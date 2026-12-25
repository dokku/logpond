package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"io"
	"net"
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
		{Timestamp: now, Source: "default", Level: "info", Attributes: map[string]any{}, Rest: "a"},
		{Timestamp: now, Source: "default", Level: "info", Attributes: map[string]any{}, Rest: "b"},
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

// TestSealCommand_BadArgumentsNotPrinted: no error repeats a part of an
// argument that can hold a password or a token (#415).
func TestSealCommand_BadArgumentsNotPrinted(t *testing.T) {
	t.Setenv("LOGPOND_URL", "")
	t.Setenv("LOGPOND_API_TOKEN", "")
	const badURL = "the server URL is not valid"
	for _, c := range []struct {
		args []string
		want string
		code int
	}{
		{[]string{"-url", "http://usersecret:pass/secret@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "http://usersecret:pass#secret@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "http://usersecret:pass%secret@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "http://usersecret:pass?secret@127.0.0.1:1"}, badURL, 0},
		// These parse, with the user as the host and digits as the port.
		{[]string{"-url", "http://127.0.0.1:1/secret@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "http://127.0.0.1:1#secret@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "http://127.0.0.1:1?secret@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "http://usersecret/more@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "http://127.0.0.1:1/2%40secret"}, badURL, 0},
		{[]string{"-url", "http://127.0.0.1:1?2%40secret"}, badURL, 0},
		{[]string{"-url", "http://127.0.0.1:1#2%40secret"}, badURL, 0},
		{[]string{"-url", "usersecret:passsecret@127.0.0.1:1"}, badURL, 0},
		{[]string{"-url", "secret@127.0.0.1"}, badURL, 0},
		{[]string{"-url", "http://:80/secret"}, badURL, 0},
		{[]string{"-url", "http://user\x7fsecret@127.0.0.1:1"}, badURL, 0},
		{[]string{"http://u:secret@127.0.0.1:1"}, "unexpected argument", 2},
		{[]string{"---url=http://u:secret@127.0.0.1:1"}, "not valid", 2},
		{[]string{"-urlhttp://u:secret@127.0.0.1:1"}, "not valid", 2},
		{[]string{"-timeout", "http://u:secret@127.0.0.1:1"}, "not valid", 2},
		{[]string{"-nope"}, "not defined: -nope", 2},
		{[]string{"-url", "http://127.0.0.1:1", "-token-file", "lp_secret"}, "reading the API token", 0},
	} {
		var out, errOut bytes.Buffer
		err := runSeal(c.args, nil, &out, &errOut)
		if err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error()+out.String()+errOut.String(), "secret") {
			t.Errorf("%q = %v (stderr %q), want %q without the argument", c.args, err, errOut.String(), c.want)
		}
		if c.want == badURL && !strings.Contains(err.Error(), "percent-encode") {
			t.Errorf("%q = %v, want it to say to percent-encode", c.args, err)
		}
		var ee *exitError
		if c.code != 0 && (!errors.As(err, &ee) || ee.code != c.code) {
			t.Errorf("%q = %v, want exit %d", c.args, err, c.code)
		}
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

// TestSealCommand_TransportErrorEscaped: what a proxy answers to a
// CONNECT, and the names in a certificate, reach the terminal escaped
// (#415). The proxy run is a child process, because net/http reads the
// variables once.
func TestSealCommand_TransportErrorEscaped(t *testing.T) {
	run := func(u string) {
		var out, errOut bytes.Buffer
		err := runSeal([]string{"-url", u}, nil, &out, &errOut)
		if err == nil || strings.ContainsAny(err.Error(), "\x1b\x07\u202e") || !strings.Contains(err.Error(), `\x1b[2J`) {
			t.Errorf("error = %q, want the server's text in it, escaped", err)
		}
	}
	if os.Getenv("SEAL_CONNECT_CHILD") != "" {
		run("https://192.0.2.1:8443")
		return
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_, _ = http.ReadRequest(bufio.NewReader(c))
			_, _ = c.Write([]byte("HTTP/1.1 502 \x1b[2J\x07\u202egone\r\n\r\n"))
			_ = c.Close()
		}
	}()
	proxy := "http://" + l.Addr().String()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSealCommand_TransportErrorEscaped$")
	cmd.Env = append(os.Environ(), "SEAL_CONNECT_CHILD=1", "HTTPS_PROXY="+proxy, "https_proxy="+proxy,
		"NO_PROXY=", "no_proxy=", "LOGPOND_API_TOKEN=")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("child: %v\n%q", err, out)
	}

	// errors.As still finds the cause.
	shown := printableError(&url.Error{Op: "Post", URL: "http://secret", Err: x509.HostnameError{
		Certificate: &x509.Certificate{Subject: pkix.Name{CommonName: "x"}, DNSNames: []string{"\x1b[2J"}}, Host: "h"}})
	var he x509.HostnameError
	if !errors.As(shown, &he) || strings.ContainsAny(shown.Error(), "\x1b") || strings.Contains(shown.Error(), "secret") {
		t.Errorf("printableError = %q, want it escaped with its cause", shown)
	}
}

// TestSealCommand_IPv6ListenAddress: the server's own address can be an
// IPv6 one, with or without brackets.
func TestSealCommand_IPv6ListenAddress(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", filepath.Join(t.TempDir(), "none.yaml"))
	t.Setenv("LOGPOND_PORT", "8080")
	for listen, want := range map[string]string{
		"[::1]":         "http://[::1]:8080",
		"::1":           "http://[::1]:8080",
		"[::]":          "http://[::1]:8080",
		"::":            "http://[::1]:8080",
		"2001:db8::7":   "http://[2001:db8::7]:8080",
		"[fe80::1%en0]": "http://[fe80::1%25en0]:8080",
		"0.0.0.0":       "http://127.0.0.1:8080",
		"192.0.2.1":     "http://192.0.2.1:8080",
	} {
		t.Setenv("LOGPOND_LISTEN_ADDRESS", listen)
		got, err := serverURLFromConfig()
		if err != nil || got != want {
			t.Errorf("listen_address %s: %q, %v; want %q", listen, got, err, want)
			continue
		}
		if _, err := sealURL(got); err != nil {
			t.Errorf("listen_address %s: %v", listen, err)
		}
	}
}
