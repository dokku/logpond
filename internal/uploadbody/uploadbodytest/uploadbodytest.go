// Package uploadbodytest sends requests over a raw connection, the way
// a browser uploads: the whole body is written while the answer is
// read, and a later request can reuse the connection (#287). Go's own
// client reads an early answer and so hides a server that closes the
// connection on an unread body.
package uploadbodytest

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"testing"
	"time"
)

// Conn is a raw keep-alive connection to a test server.
type Conn struct {
	t    testing.TB
	host string
	nc   net.Conn
	br   *bufio.Reader
}

// Dial connects to the server at base (an httptest.Server URL). Every
// read and write fails after 20 seconds, so a regression fails the test
// rather than hanging it.
func Dial(t testing.TB, base string) *Conn {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	nc, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	_ = nc.SetDeadline(time.Now().Add(20 * time.Second))
	t.Cleanup(func() { _ = nc.Close() })
	return &Conn{t: t, host: u.Host, nc: nc, br: bufio.NewReader(nc)}
}

// Request is one request to send.
type Request struct {
	Method string
	Path   string
	Header http.Header
	// Body is written after the headers, from a goroutine. Nil sends
	// the headers only.
	Body io.Reader
	// ContentLength is sent as Content-Length; -1 sends the body
	// chunked.
	ContentLength int64
	// AfterHalf, when set, runs once half of ContentLength is written.
	AfterHalf func()
}

// Result is the answer and what happened to the body's write.
type Result struct {
	Resp *http.Response
	Body string
	// Wrote is the number of body bytes written, and WriteErr the
	// error that stopped the write, if any. Both are final only once
	// Wait returns.
	wrote    chan int64
	writeErr chan error
	Wrote    int64
	WriteErr error
}

// Wait waits for the body's write to finish and fills Wrote and
// WriteErr.
func (r *Result) Wait() {
	r.Wrote = <-r.wrote
	r.WriteErr = <-r.writeErr
}

// Do writes req and reads the answer while the body is written.
func (c *Conn) Do(req Request) *Result {
	c.t.Helper()
	head := fmt.Sprintf("%s %s HTTP/1.1\r\nHost: %s\r\n", req.Method, req.Path, c.host)
	for k, vs := range req.Header {
		for _, v := range vs {
			head += k + ": " + v + "\r\n"
		}
	}
	if req.ContentLength < 0 {
		head += "Transfer-Encoding: chunked\r\n"
	} else {
		head += fmt.Sprintf("Content-Length: %d\r\n", req.ContentLength)
	}
	head += "\r\n"
	if _, err := io.WriteString(c.nc, head); err != nil {
		c.t.Fatalf("writing headers: %v", err)
	}
	res := &Result{wrote: make(chan int64, 1), writeErr: make(chan error, 1)}
	go func() {
		n, err := c.writeBody(req)
		res.wrote <- n
		res.writeErr <- err
	}()
	resp, err := http.ReadResponse(c.br, nil)
	if err != nil {
		res.Wait()
		c.t.Fatalf("reading the answer: %v (wrote %d body bytes, write error %v)", err, res.Wrote, res.WriteErr)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatalf("reading the answer's body: %v", err)
	}
	res.Resp, res.Body = resp, string(b)
	return res
}

func (c *Conn) writeBody(req Request) (int64, error) {
	if req.Body == nil {
		return 0, nil
	}
	var dst io.Writer = c.nc
	var cw io.WriteCloser
	if req.ContentLength < 0 {
		cw = httputil.NewChunkedWriter(c.nc)
		dst = cw
	}
	half := req.ContentLength / 2
	var n int64
	buf := make([]byte, 32<<10)
	for {
		m, rerr := req.Body.Read(buf)
		if m > 0 {
			w, err := dst.Write(buf[:m])
			n += int64(w)
			if err != nil {
				return n, err
			}
			if req.AfterHalf != nil && n >= half {
				req.AfterHalf()
				req.AfterHalf = nil
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return n, rerr
		}
	}
	if cw != nil {
		if err := cw.Close(); err != nil {
			return n, err
		}
		if _, err := io.WriteString(c.nc, "\r\n"); err != nil {
			return n, err
		}
	}
	return n, nil
}

// KeptAlive reports whether resp leaves the connection open: no
// Connection: close.
func KeptAlive(resp *http.Response) bool { return !resp.Close }
