package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"golang.org/x/term"

	"github.com/dokku/logpond/internal/config"
)

// #392: `logpond seal` seals the open segments of a running Logpond now,
// through POST /api/admin/segments/seal, and waits for the seals.

const sealUsage = `Usage: logpond seal [flags]

Seal every open segment of a running Logpond now, without waiting for its
window to close, and wait for the seals to finish. Events that arrive
afterwards go to a new active segment.

With sign-in on, pass an admin API token that can write in a file with
-token-file, or with "-token-file -" to type it at a prompt or pipe it
in. LOGPOND_API_TOKEN is read too, but setting it in the command line
shows the token in the process list and the shell history.

The URL defaults to $LOGPOND_URL, or else to the address the server itself
listens on, read from the same config as the server: $LOGPOND_CONFIG (or
/etc/logpond/config.yaml) with LOGPOND_* overrides and Dokku's $PORT, with
127.0.0.1 for a server listening on every address.

Flags:
`

// sealSegmentView is the part of a sealed segment the command prints.
type sealSegmentView struct {
	RowCount  int64   `json:"row_count"`
	SizeBytes int64   `json:"size_bytes"`
	LocalPath *string `json:"local_path"`
}

type sealResultJSON struct {
	ID      string           `json:"id"`
	Status  string           `json:"status"`
	Segment *sealSegmentView `json:"segment"`
	Error   *string          `json:"error"`
}

func runSeal(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("seal", flag.ContinueOnError)
	// The flag package prints an argument it cannot use, which can be a
	// URL with a password; flagError replaces its message (#415).
	fs.SetOutput(io.Discard)
	baseURL := fs.String("url", "", "base URL of the running Logpond (default $LOGPOND_URL, or the server's own address from its config)")
	timeout := fs.Duration("timeout", time.Hour, "how long to wait for the seals; 0 waits without a limit")
	tokenFile := fs.String("token-file", "", "file holding the API token, or - to read it from standard input; used instead of $LOGPOND_API_TOKEN")
	asJSON := fs.Bool("json", false, "print the API's JSON response instead of text")
	fs.Usage = func() {
		fmt.Fprint(stderr, sealUsage)
		fs.SetOutput(stderr)
		fs.PrintDefaults()
		fs.SetOutput(io.Discard)
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return &exitError{code: 2, err: flagError(err)}
	}
	if fs.NArg() > 0 {
		fs.Usage()
		return &exitError{code: 2, err: errors.New("seal: unexpected argument; pass the server's URL with -url")}
	}

	base := *baseURL
	if base == "" {
		base = os.Getenv("LOGPOND_URL")
	}
	fromConfig := base == ""
	if fromConfig {
		u, err := serverURLFromConfig()
		if err != nil {
			return err
		}
		base = u
	}

	target, err := sealURL(base)
	if err != nil {
		return err
	}

	token, err := sealToken(*tokenFile, stdin, stderr)
	if err != nil {
		return err
	}

	ctx := context.Background()
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, nil)
	if err != nil {
		return errSealURL
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	shown := displayURL(req.URL)
	resp, err := sealClient(fromConfig).Do(req)
	if err != nil {
		err = fmt.Errorf("%s: %w", shown, printableError(err))
		if ctx.Err() != nil {
			return fmt.Errorf("seal: gave up waiting after %s; the seals already started still run, so check the Segments view: %w", *timeout, err)
		}
		return fmt.Errorf("seal: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return fmt.Errorf("seal: %s from %s: redirects are not followed; pass the server's final address with -url", printable(resp.Status), shown)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return fmt.Errorf("seal: reading the response: %w", printableError(err))
	}
	// A body that is not JSON (a proxy's error page) is not printed.
	if *asJSON && json.Valid(body) {
		fmt.Fprintln(stdout, printableJSON(bytes.TrimSpace(body)))
	}

	var ok struct {
		Segments []sealResultJSON `json:"segments"`
		Message  string           `json:"message"`
	}
	var fail struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Details struct {
				Segments []sealResultJSON `json:"segments"`
			} `json:"details"`
		} `json:"error"`
	}
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(body, &ok); err != nil {
			return fmt.Errorf("seal: unexpected response: %w", printableError(err))
		}
		if !*asJSON {
			printSealResults(stdout, ok.Segments)
			fmt.Fprintln(stdout, printable(ok.Message))
		}
		return nil
	}
	if json.Unmarshal(body, &fail) != nil || fail.Error.Code == "" {
		return fmt.Errorf("seal: %s from %s", printable(resp.Status), shown)
	}
	if !*asJSON {
		printSealResults(stdout, fail.Error.Details.Segments)
	}
	return fmt.Errorf("seal: %s (%d %s)", printable(fail.Error.Message), resp.StatusCode, printable(fail.Error.Code))
}

// errSealURL is the error for a server URL that cannot be used. It
// repeats nothing of the URL: with a special character left as it is in
// a password, any part of what was parsed can be the password (#415).
var errSealURL = errors.New("seal: the server URL is not valid: write it as http://host:port or https://host:port, and percent-encode special characters in a user name or password (/ is %2F, # is %23, % is %25, ? is %3F, @ is %40); there can be no @ after the host, encoded or not")

// sealURL is the endpoint's URL on the server at base. An @ after the
// host means that the host ended early, at a /, ? or # in a password, so
// that the request would go to a host named after the user, and its
// error would print the rest. An encoded @ there means the same.
func sealURL(base string) (string, error) {
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return "", errSealURL
	}
	query, err := url.QueryUnescape(u.RawQuery)
	if err != nil || strings.Contains(u.Path+query+u.Fragment, "@") {
		return "", errSealURL
	}
	return strings.TrimRight(base, "/") + "/api/admin/segments/seal", nil
}

// flagName matches the flag errors that hold only a flag's name.
var flagName = regexp.MustCompile(`^flag (provided but not defined|needs an argument): -[a-z-]{1,20}$`)

// flagError is the flag package's err without the argument it quotes.
func flagError(err error) error {
	if flagName.MatchString(err.Error()) {
		return fmt.Errorf("seal: %w", err)
	}
	return errors.New("seal: a flag or its value is not valid")
}

// sealClient is the command's HTTP client. It follows no redirect, which
// could take the request, and its token, somewhere else. To a server
// found through its own config it uses no proxy: that server is on this
// host, or at its own listen address.
func sealClient(fromConfig bool) *http.Client {
	t := &http.Transport{Proxy: http.ProxyFromEnvironment, TLSHandshakeTimeout: 10 * time.Second}
	if fromConfig {
		t.Proxy = nil
	}
	return &http.Client{
		Transport:     t,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// maxTokenBytes is the most sealToken reads; a token is under 100 bytes.
const maxTokenBytes = 4096

// sealToken is the API token: from the file at path, from standard input
// when path is "-" (without echo at a terminal), or from
// LOGPOND_API_TOKEN when path is empty. Its errors never hold the token.
func sealToken(path string, stdin io.Reader, stderr io.Writer) (string, error) {
	if path == "" {
		return checkToken(os.Getenv("LOGPOND_API_TOKEN"), "LOGPOND_API_TOKEN")
	}
	from := "the token file"
	var data []byte
	var err error
	if path == "-" {
		from = "standard input"
		if f, ok := stdin.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
			fmt.Fprint(stderr, "API token: ")
			data, err = term.ReadPassword(int(f.Fd()))
			fmt.Fprintln(stderr)
		} else {
			data, err = io.ReadAll(io.LimitReader(stdin, maxTokenBytes+1))
		}
	} else {
		var f *os.File
		if f, err = os.Open(path); err == nil {
			defer f.Close()
			data, err = io.ReadAll(io.LimitReader(f, maxTokenBytes+1))
		}
	}
	if err != nil {
		// Without the path: a token given in its place would be printed.
		var pe *os.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return "", fmt.Errorf("seal: reading the API token from %s: %w", from, err)
	}
	tok, err := checkToken(strings.TrimSpace(string(data)), from)
	if err == nil && tok == "" {
		err = fmt.Errorf("seal: no API token in %s", from)
	}
	return tok, err
}

// checkToken refuses what can't be a token, without repeating it.
func checkToken(tok, from string) (string, error) {
	if len(tok) > maxTokenBytes || strings.IndexFunc(tok, func(r rune) bool { return r <= ' ' || r > '~' }) >= 0 {
		return "", fmt.Errorf("seal: %s does not hold one API token", from)
	}
	return tok, nil
}

// displayURL is u for a message: without its user, password and query,
// any of which can be a secret.
func displayURL(u *url.URL) string {
	return printable((&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String())
}

// withoutURL drops the URL that net/url and net/http put in their errors.
func withoutURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// printableError is err, from a request, as it may be shown: without the
// URL, and with the text in it that a server or a proxy sent, such as
// the answer to a CONNECT or the names in a certificate, escaped. err is
// still there for errors.As.
func printableError(err error) error {
	err = withoutURL(err)
	return &shownError{text: printable(err.Error()), err: err}
}

type shownError struct {
	text string
	err  error
}

func (e *shownError) Error() string { return e.text }
func (e *shownError) Unwrap() error { return e.err }

// printable escapes the characters of server text that a terminal could
// act on or that hide text: control characters (escape sequences, line
// breaks) and invisible ones such as direction overrides.
func printable(s string) string {
	var b strings.Builder
	for _, r := range s {
		if strconv.IsPrint(r) {
			b.WriteRune(r)
			continue
		}
		q := strconv.QuoteRune(r)
		b.WriteString(q[1 : len(q)-1])
	}
	return b.String()
}

// printableJSON escapes the same characters in a JSON document, as JSON
// does, so the document keeps its meaning. JSON has them only inside
// strings, besides the line breaks and tabs between values.
func printableJSON(body []byte) string {
	var b strings.Builder
	for _, r := range string(body) {
		switch {
		case r == '\n' || r == '\t' || strconv.IsPrint(r):
			b.WriteRune(r)
		case r == '\r':
		case r > 0xffff:
			hi, lo := utf16.EncodeRune(r)
			fmt.Fprintf(&b, `\u%04x\u%04x`, hi, lo)
		default:
			fmt.Fprintf(&b, `\u%04x`, r)
		}
	}
	return b.String()
}

func printSealResults(w io.Writer, results []sealResultJSON) {
	for _, r := range results {
		id := printable(r.ID)
		switch {
		case r.Status == "sealed" && r.Segment != nil:
			path := ""
			if r.Segment.LocalPath != nil {
				path = " " + printable(*r.Segment.LocalPath)
			}
			fmt.Fprintf(w, "sealed %s: %d events, %d bytes%s\n", id, r.Segment.RowCount, r.Segment.SizeBytes, path)
		case r.Status == "empty":
			fmt.Fprintf(w, "removed %s: it held no events\n", id)
		case r.Error != nil:
			fmt.Fprintf(w, "failed %s: %s\n", id, printable(*r.Error))
		default:
			fmt.Fprintf(w, "%s %s\n", printable(r.Status), id)
		}
	}
}

// serverURLFromConfig is the URL of the server started next to the
// command, from the config the server reads (config.Load): its port,
// with LOGPOND_PORT, then Dokku's PORT, over the file's, and its listen
// address, loopback for a server listening on every address.
func serverURLFromConfig() (string, error) {
	path := configPathFromEnv()
	cfg, err := config.Load(path)
	if err != nil {
		return "", fmt.Errorf("seal: reading the server's config to find its address (pass -url or set LOGPOND_URL): %w", err)
	}
	host := listenHost(cfg.ListenAddress)
	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}
	// url.URL writes an address's zone as a URL needs it.
	u := url.URL{Scheme: "http", Host: listenAddr(host, cfg.Port)}
	return u.String(), nil
}
