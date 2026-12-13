// Package uploadbody lets a handler that refuses a request before
// reading all of its body read and discard the rest first, so the
// client sees the answer (#287).
//
// Go's server discards at most 256KB of a body the handler left unread
// and then closes the connection. A client that sends its whole body
// before it reads the answer, as browsers do, then gets a reset instead
// of the refusal. Draining the rest keeps the connection open until the
// client has sent everything and reads the answer.
package uploadbody

import (
	"io"
	"net/http"
	"strings"
	"time"
)

// MaxImportBody caps a single import request body (PRD §13.12).
const MaxImportBody int64 = 5 << 30

// TooLargeText is the refusal for an import whose Content-Length is over
// MaxImportBody, shared by /api/import, the Admin form and its check.
const TooLargeText = "the upload is larger than the 5GB import limit"

// Options bounds a drain.
type Options struct {
	// Max is the most body bytes the request may carry. A request
	// declaring more is not drained: it was refused without reading,
	// and the connection closes after the answer.
	Max int64
	// DrainUnknownLength drains a body of unknown length (chunked) up
	// to Max. When false such a body is left to Go, which reads up to
	// 256KB of it and then closes the connection.
	DrainUnknownLength bool
}

// The rest of a refused body must arrive within drainGrace plus
// drainRate per remaining byte: 5 minutes plus 4 seconds per MiB, an
// average of 256KiB/s (2Mbit/s), which most home uplinks beat. A
// slower client has its connection closed, as before #287. Variables
// so tests can shorten them.
var (
	drainGrace       = 5 * time.Minute
	drainRate  int64 = 256 << 10
)

// Tracker counts what a handler reads of a request body, so Drain
// knows how much is left.
type Tracker struct {
	r    *http.Request
	body *countingBody
}

type countingBody struct {
	rc    io.ReadCloser
	n     int64
	reads bool
}

func (c *countingBody) Read(p []byte) (int, error) {
	c.reads = true
	n, err := c.rc.Read(p)
	c.n += int64(n)
	return n, err
}

func (c *countingBody) Close() error { return c.rc.Close() }

// Track replaces r.Body with a reader that counts the bytes read. Call
// it before anything else wraps or reads the body, and defer Drain
// after any deferred r.Body.Close, so the drain runs first.
//
// It relies on the handler's r not being the server's own request
// (w.req): net/http checks that request's Body, its own body or
// Expect: 100-continue reader, when it writes the answer. chi's router
// and the auth middleware hand handlers a copy (r.WithContext), so this
// holds for every route; a handler served bare as an http.HandlerFunc
// would break the Expect: 100-continue case. The disk monitor's
// AdmitUpload and http.MaxBytesReader rely on the same thing.
func Track(r *http.Request) *Tracker {
	t := &Tracker{r: r, body: &countingBody{rc: r.Body}}
	r.Body = t.body
	return t
}

// Drain reads and discards what is left of the body, after the handler
// has written its answer and before the server sends it. It reads the
// raw body, under any reader the handler wrapped around it since, so a
// wrapper that stopped with an error doesn't stop the drain.
func (t *Tracker) Drain(w http.ResponseWriter, opts Options) {
	drain(w, t.r, t.body, t.body.n, t.body.reads, opts)
}

// DrainUnread is Drain for a handler that refuses before anything has
// read the body, and so needs no Tracker.
func DrainUnread(w http.ResponseWriter, r *http.Request, opts Options) {
	drain(w, r, r.Body, 0, false, opts)
}

func drain(w http.ResponseWriter, r *http.Request, body io.Reader, read int64, readAny bool, opts Options) {
	if body == nil || r.ContentLength > opts.Max {
		return
	}
	// With Expect: 100-continue and nothing read, net/http never sent
	// 100 Continue and answers before the client sends the body; reading
	// now would make it send the body only to discard it.
	if !readAny && expectsContinue(r) {
		return
	}
	remaining := r.ContentLength - read
	if r.ContentLength < 0 {
		if !opts.DrainUnknownLength {
			return
		}
		remaining = opts.Max - read
	}
	if remaining <= 0 {
		return
	}
	// Past the deadline the read fails (net/http's connReader cancels
	// the request context, harmless since the drain runs last), the
	// body keeps that error, and the server closes the connection after
	// the answer: what happened before #287. Not every writer supports
	// it; the drain then runs without one.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(deadlineFor(remaining)))
	_, _ = io.CopyN(io.Discard, body, remaining)
}

func deadlineFor(remaining int64) time.Duration {
	return drainGrace + time.Duration(remaining)*time.Second/time.Duration(drainRate)
}

func expectsContinue(r *http.Request) bool {
	return r.ProtoAtLeast(1, 1) && strings.EqualFold(strings.TrimSpace(r.Header.Get("Expect")), "100-continue")
}
