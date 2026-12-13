package uploadbody

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/uploadbody/uploadbodytest"
)

// countReader counts what is read from it.
type countReader struct {
	r io.Reader
	n int64
}

func (c *countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (c *countReader) Close() error { return nil }

func newReq(contentLength int64, body int64, expect bool) (*http.Request, *countReader) {
	cr := &countReader{r: io.LimitReader(zeros{}, body)}
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	r.Body = cr
	r.ContentLength = contentLength
	if expect {
		r.Header.Set("Expect", "100-continue")
	}
	return r, cr
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestDrain(t *testing.T) {
	cases := []struct {
		name    string
		cl      int64 // Content-Length, -1 unknown
		body    int64 // bytes the client has
		read    int64 // bytes the handler reads first
		expect  bool
		opts    Options
		drained int64 // what Drain itself reads
	}{
		{"the rest of a known length", 1000, 1000, 100, false, Options{Max: 5000}, 900},
		{"nothing read", 1000, 1000, 0, false, Options{Max: 5000}, 1000},
		{"nothing left", 1000, 1000, 1000, false, Options{Max: 5000}, 0},
		{"no body", 0, 0, 0, false, Options{Max: 5000}, 0},
		{"over the cap", 6000, 6000, 0, false, Options{Max: 5000}, 0},
		{"unknown length, not drained", -1, 3000, 0, false, Options{Max: 5000}, 0},
		{"unknown length, drained to its end", -1, 3000, 0, false, Options{Max: 5000, DrainUnknownLength: true}, 3000},
		{"unknown length, stopped at the cap", -1, 9000, 0, false, Options{Max: 5000, DrainUnknownLength: true}, 5000},
		{"unknown length, the cap counts what was read", -1, 9000, 1000, false, Options{Max: 5000, DrainUnknownLength: true}, 4000},
		{"expect-continue, nothing read", 1000, 1000, 0, true, Options{Max: 5000}, 0},
		{"expect-continue, partly read", 1000, 1000, 10, true, Options{Max: 5000}, 990},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, cr := newReq(tc.cl, tc.body, tc.expect)
			tr := Track(r)
			if tc.read > 0 {
				if _, err := io.CopyN(io.Discard, r.Body, tc.read); err != nil {
					t.Fatal(err)
				}
			}
			tr.Drain(httptest.NewRecorder(), tc.opts)
			if got := cr.n - tc.read; got != tc.drained {
				t.Fatalf("drained %d, want %d", got, tc.drained)
			}
		})
	}
}

func TestDrainUnread(t *testing.T) {
	r, cr := newReq(-1, 9000, false)
	DrainUnread(httptest.NewRecorder(), r, Options{Max: 5000, DrainUnknownLength: true})
	if cr.n != 5000 {
		t.Fatalf("drained %d, want 5000", cr.n)
	}
	r, cr = newReq(4000, 4000, false)
	DrainUnread(httptest.NewRecorder(), r, Options{Max: 5000})
	if cr.n != 4000 {
		t.Fatalf("drained %d, want 4000", cr.n)
	}
	r, cr = newReq(4000, 4000, true)
	DrainUnread(httptest.NewRecorder(), r, Options{Max: 5000})
	if cr.n != 0 {
		t.Fatalf("drained %d of an Expect: 100-continue body nothing read", cr.n)
	}
}

func TestDeadlineFor(t *testing.T) {
	if d := deadlineFor(24 << 20); d != 6*time.Minute+36*time.Second {
		t.Fatalf("24MiB: %v", d)
	}
	if d := deadlineFor(1); d < drainGrace {
		t.Fatalf("1 byte: %v", d)
	}
}

// A client that stops sending is cut off at the deadline: the drain
// returns and the connection closes, instead of holding the handler.
func TestDrain_StopsAtDeadline(t *testing.T) {
	defer func(g time.Duration, r int64) { drainGrace, drainRate = g, r }(drainGrace, drainRate)
	drainGrace, drainRate = 300*time.Millisecond, 1<<40

	done := make(chan time.Duration, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /", func(w http.ResponseWriter, r *http.Request) {
		// A copy, as chi and the auth middleware hand handlers (see
		// Track); http.ServeMux passes the server's own request.
		r = r.WithContext(r.Context())
		tr := Track(r)
		start := time.Now()
		w.WriteHeader(http.StatusTooManyRequests)
		tr.Drain(w, Options{Max: 1 << 30})
		done <- time.Since(start)
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	c := uploadbodytest.Dial(t, ts.URL)
	// Headers and a little of the body, then nothing.
	res := c.Do(uploadbodytest.Request{
		Method:        http.MethodPost,
		Path:          "/",
		Body:          strings.NewReader("only this"),
		ContentLength: 1 << 20,
	})
	select {
	case d := <-done:
		if d > 5*time.Second {
			t.Fatalf("the drain took %v", d)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the drain did not stop at its deadline")
	}
	if res.Resp.StatusCode != http.StatusTooManyRequests || uploadbodytest.KeptAlive(res.Resp) {
		t.Fatalf("answer: %d, close %v", res.Resp.StatusCode, res.Resp.Close)
	}
}
