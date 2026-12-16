package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"time"
)

// traceHeader names the columns of -trace-file. Times are microseconds
// from the request's start (when loadgen called client.Do), -1 for a
// phase the request never reached. start_unix_ns is the wall clock at
// that start, for joining with a server-side capture.
const traceHeader = "start_unix_ns,latency_us,status,body_bytes,reused,was_idle,idle_us,local_port,got_conn_us,connect_start_us,connect_done_us,wrote_headers_us,wrote_request_us,first_byte_us,error\n"

// tracer writes one CSV line per request (#228). It is safe for
// concurrent use by the workers.
type tracer struct {
	mu        sync.Mutex
	w         *bufio.Writer
	lastFlush time.Time
	err       error
}

func newTracer(w io.Writer) *tracer {
	t := &tracer{w: bufio.NewWriterSize(w, 64<<10), lastFlush: time.Now()}
	_, t.err = t.w.WriteString(traceHeader)
	return t
}

// write appends one line, flushing at most once a second so a run that
// is killed loses at most a second of lines.
func (t *tracer) write(line string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return
	}
	if _, err := t.w.WriteString(line); err != nil {
		t.err = err
		return
	}
	if now := time.Now(); now.Sub(t.lastFlush) >= time.Second {
		t.err = t.w.Flush()
		t.lastFlush = now
	}
}

// Close flushes what is buffered and returns the first write error.
func (t *tracer) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return t.err
	}
	return t.w.Flush()
}

// csvSafe keeps an error message inside its CSV column.
var csvSafe = strings.NewReplacer(",", ";", "\"", "'", "\n", " ", "\r", " ")

// requestTrace collects one request's httptrace events. The hooks can
// run on the transport's own goroutines, so every field is under mu.
type requestTrace struct {
	mu           sync.Mutex
	gotConn      time.Time
	reused       bool
	wasIdle      bool
	idle         time.Duration
	localPort    int
	connectStart time.Time
	connectDone  time.Time
	wroteHeaders time.Time
	wroteRequest time.Time
	firstByte    time.Time
}

func (r *requestTrace) clientTrace() *httptrace.ClientTrace {
	now := func(dst *time.Time) {
		r.mu.Lock()
		if dst.IsZero() {
			*dst = time.Now()
		}
		r.mu.Unlock()
	}
	return &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.gotConn = time.Now()
			r.reused, r.wasIdle, r.idle = info.Reused, info.WasIdle, info.IdleTime
			if info.Conn != nil {
				if a, ok := info.Conn.LocalAddr().(*net.TCPAddr); ok {
					r.localPort = a.Port
				}
			}
		},
		ConnectStart:         func(string, string) { now(&r.connectStart) },
		ConnectDone:          func(string, string, error) { now(&r.connectDone) },
		WroteHeaders:         func() { now(&r.wroteHeaders) },
		WroteRequest:         func(httptrace.WroteRequestInfo) { now(&r.wroteRequest) },
		GotFirstResponseByte: func() { now(&r.firstByte) },
	}
}

// record formats the request as one -trace-file line.
func (r *requestTrace) record(start time.Time, latency time.Duration, status, bodyBytes int, err error) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	off := func(t time.Time) string {
		if t.IsZero() {
			return "-1"
		}
		return strconv.FormatInt(t.Sub(start).Microseconds(), 10)
	}
	b := func(v bool) string {
		if v {
			return "1"
		}
		return "0"
	}
	msg := ""
	if err != nil {
		msg = csvSafe.Replace(err.Error())
	}
	return fmt.Sprintf("%d,%d,%d,%d,%s,%s,%d,%d,%s,%s,%s,%s,%s,%s,%s\n",
		start.UnixNano(), latency.Microseconds(), status, bodyBytes,
		b(r.reused), b(r.wasIdle), r.idle.Microseconds(), r.localPort,
		off(r.gotConn), off(r.connectStart), off(r.connectDone),
		off(r.wroteHeaders), off(r.wroteRequest), off(r.firstByte), msg)
}
