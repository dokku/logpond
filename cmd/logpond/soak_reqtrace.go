//go:build soaksample

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5/middleware"
)

// soakTraceRequests, when LOGPOND_SOAK_REQTRACE names a file, writes one
// CSV line per HTTP request with the times Go saw it at (#228): when its
// connection was accepted (first request on a connection only), when the
// first bytes of the request were read, when the handler chain started
// and ended, and when the last bytes of its response were written. It
// wraps ln and sets srv's ConnContext and Handler, so it must run before
// Serve. Built only with -tags soaksample.
//
// These are Go's times. A goroutine stopped by a CFS throttle or waiting
// to run reads late, so the wait before first_read is not in this trace;
// a capture of the wire (tcpdump) gives it.
func soakTraceRequests(srv *http.Server, ln net.Listener, logger *slog.Logger) net.Listener {
	path := os.Getenv("LOGPOND_SOAK_REQTRACE")
	if path == "" {
		return ln
	}
	f, err := os.Create(path)
	if err != nil {
		logger.Warn("soak request trace off", "path", path, "err", err)
		return ln
	}
	tr := newReqTracer(f, logger)
	logger.Info("soak request trace on", "path", path)
	srv.ConnContext = chainConnContext(srv.ConnContext, func(ctx context.Context, c net.Conn) context.Context {
		if tc, ok := c.(*traceConn); ok {
			return context.WithValue(ctx, traceConnKey{}, tc)
		}
		return ctx
	})
	srv.Handler = tr.wrap(srv.Handler)
	return &traceListener{Listener: ln, tr: tr}
}

func chainConnContext(prev, next func(context.Context, net.Conn) context.Context) func(context.Context, net.Conn) context.Context {
	if prev == nil {
		return next
	}
	return func(ctx context.Context, c net.Conn) context.Context { return next(prev(ctx, c), c) }
}

type traceConnKey struct{}

// reqTraceHeader names the trace's columns; times are Unix nanoseconds,
// 0 where not recorded.
const reqTraceHeader = "conn,seq,remote_port,accepted_ns,first_read_ns,handler_start_ns,handler_end_ns,last_write_ns,status,content_length,route\n"

// reqTracer writes trace lines from a buffered channel on its own
// goroutine, so a slow disk never holds a request; a line that does not
// fit is dropped and counted. It flushes once a second and is not
// flushed at shutdown, so lines written in the last second before the
// process exits, such as the records of connections closed by the
// shutdown, can be missing. After a write error it stops writing, logs
// once and drops the rest.
type reqTracer struct {
	lines   chan string
	dropped atomic.Int64
	nextID  atomic.Uint64
}

func newReqTracer(w io.WriteCloser, logger *slog.Logger) *reqTracer {
	t := &reqTracer{lines: make(chan string, 4096)}
	go t.run(w, logger)
	return t
}

func (t *reqTracer) run(w io.WriteCloser, logger *slog.Logger) {
	bw := bufio.NewWriterSize(w, 64<<10)
	_, _ = bw.WriteString(reqTraceHeader)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var reported int64
	for {
		select {
		case line := <-t.lines:
			if _, err := bw.WriteString(line); err != nil {
				logger.Warn("soak request trace write failed", "err", err)
				_ = w.Close()
				return
			}
		case <-tick.C:
			_ = bw.Flush()
			if d := t.dropped.Load(); d != reported {
				logger.Warn("soak request trace dropped lines", "total", d)
				reported = d
			}
		}
	}
}

func (t *reqTracer) emit(line string) {
	select {
	case t.lines <- line:
	default:
		t.dropped.Add(1)
	}
}

type traceListener struct {
	net.Listener
	tr *reqTracer
}

func (l *traceListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return c, err
	}
	port := 0
	if a, ok := c.RemoteAddr().(*net.TCPAddr); ok {
		port = a.Port
	}
	return &traceConn{Conn: c, tr: l.tr, id: l.tr.nextID.Add(1), port: port, accepted: time.Now(), awaiting: true}, nil
}

// traceConn notes the first read of each request and the last write of
// each response. A request's line is emitted when the next request's
// first bytes arrive or the connection closes, so its last_write covers
// every write of its response, including the ones net/http makes after
// the handler returns.
type traceConn struct {
	net.Conn
	tr   *reqTracer
	id   uint64
	port int

	mu        sync.Mutex
	accepted  time.Time // zeroed after the first request takes it
	awaiting  bool      // the next read with data starts a request
	firstRead time.Time
	lastWrite time.Time
	seq       int
	pending   *reqRecord
	closed    bool
}

type reqRecord struct {
	seq           int
	accepted      time.Time
	firstRead     time.Time
	start, end    time.Time
	status        int
	contentLength int64
	route         string
}

func (c *traceConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		now := time.Now()
		c.mu.Lock()
		if c.awaiting {
			c.flushLocked()
			c.awaiting = false
			c.firstRead = now
		}
		c.mu.Unlock()
	}
	return n, err
}

func (c *traceConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	now := time.Now()
	c.mu.Lock()
	c.lastWrite = now
	c.mu.Unlock()
	return n, err
}

// CloseWrite keeps net/http's half-close of TCP connections, which it
// finds by interface and the wrapper would otherwise hide.
func (c *traceConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func (c *traceConn) Close() error {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		c.flushLocked()
	}
	c.mu.Unlock()
	return c.Conn.Close()
}

// begin returns the request's first-read time and accept time (the
// latter only for a connection's first request).
func (c *traceConn) begin() (firstRead, accepted time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	firstRead, accepted = c.firstRead, c.accepted
	c.accepted = time.Time{}
	return firstRead, accepted
}

// finish keeps the request's record until its response is written; the
// next read with data starts the next request.
func (c *traceConn) finish(r reqRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	r.seq = c.seq
	c.pending = &r
	c.awaiting = true
}

func (c *traceConn) flushLocked() {
	r := c.pending
	if r == nil {
		return
	}
	c.pending = nil
	ns := func(t time.Time) int64 {
		if t.IsZero() {
			return 0
		}
		return t.UnixNano()
	}
	lastWrite := c.lastWrite
	if lastWrite.Before(r.end) {
		lastWrite = time.Time{}
	}
	c.tr.emit(fmt.Sprintf("%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%s\n",
		c.id, r.seq, c.port, ns(r.accepted), ns(r.firstRead), ns(r.start), ns(r.end), ns(lastWrite),
		r.status, r.contentLength, r.route))
}

// wrap times the whole handler chain, outside the middlewares, for every
// request on a traced connection.
func (t *reqTracer) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tc, _ := r.Context().Value(traceConnKey{}).(*traceConn)
		if tc == nil {
			next.ServeHTTP(w, r)
			return
		}
		firstRead, accepted := tc.begin()
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)
		end := time.Now()
		status := ww.Status()
		if status == 0 {
			status = http.StatusOK
		}
		tc.finish(reqRecord{accepted: accepted, firstRead: firstRead, start: start, end: end,
			status: status, contentLength: r.ContentLength, route: traceRoute(r)})
	})
}

// traceRoute groups requests by kind: the ingest route, /metrics, or
// any other.
func traceRoute(r *http.Request) string {
	switch {
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/ingest/"):
		return "ingest"
	case r.URL.Path == "/metrics":
		return "metrics"
	default:
		return "other"
	}
}
