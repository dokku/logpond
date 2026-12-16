//go:build soaksample

package main

import (
	"bytes"
	"encoding/csv"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// #228: the soak build's request trace writes one line per request with
// its connection, its sequence on it and Go's times, in order.
func TestSoakTraceRequests(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reqtrace.csv")
	t.Setenv("LOGPOND_SOAK_REQTRACE", path)

	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		time.Sleep(2 * time.Millisecond)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1}`))
	})}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln = soakTraceRequests(srv, ln, slog.New(slog.DiscardHandler))
	go func() { _ = srv.Serve(ln) }()

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
	url := "http://" + ln.Addr().String()
	var ports []int
	post := func(p string) {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
			ports = append(ports, info.Conn.LocalAddr().(*net.TCPAddr).Port)
		}})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url+p, strings.NewReader("{}\n"))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	for range 3 {
		post("/ingest/default")
	}
	post("/metrics")
	client.CloseIdleConnections()
	_ = srv.Close()

	var rows [][]string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		b, _ := os.ReadFile(path)
		rows, _ = csv.NewReader(bytes.NewReader(b)).ReadAll()
		if len(rows) == 5 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(rows) != 5 {
		t.Fatalf("got %d rows, want header + 4: %v", len(rows), rows)
	}
	col := map[string]int{}
	for i, name := range rows[0] {
		col[name] = i
	}
	num := func(row []string, c string) int64 {
		n, err := strconv.ParseInt(row[col[c]], 10, 64)
		if err != nil {
			t.Fatalf("%s=%q", c, row[col[c]])
		}
		return n
	}
	for i, row := range rows[1:] {
		if got := num(row, "seq"); got != int64(i+1) {
			t.Fatalf("row %d seq %d", i, got)
		}
		if got := num(row, "remote_port"); got != int64(ports[i]) {
			t.Fatalf("row %d remote_port %d, client port %d", i, got, ports[i])
		}
		if (num(row, "accepted_ns") != 0) != (i == 0) {
			t.Fatalf("row %d accepted_ns %d", i, num(row, "accepted_ns"))
		}
		fr, hs, he, lw := num(row, "first_read_ns"), num(row, "handler_start_ns"), num(row, "handler_end_ns"), num(row, "last_write_ns")
		if fr == 0 || fr > hs || hs > he || he > lw {
			t.Fatalf("row %d out of order: first_read %d, handler %d-%d, last_write %d", i, fr, hs, he, lw)
		}
		if he-hs < int64(2*time.Millisecond) {
			t.Fatalf("row %d handler took %dns, want the handler's 2ms sleep", i, he-hs)
		}
		if row[col["status"]] != "202" {
			t.Fatalf("row %d status %s", i, row[col["status"]])
		}
		wantRoute := "ingest"
		if i == 3 {
			wantRoute = "metrics"
		}
		if row[col["route"]] != wantRoute {
			t.Fatalf("row %d route %s", i, row[col["route"]])
		}
	}
	if c := rows[1][col["conn"]]; rows[4][col["conn"]] != c {
		t.Fatalf("all requests should share one connection: %v", rows)
	}
}

// #228: without LOGPOND_SOAK_REQTRACE the listener is left alone.
func TestSoakTraceRequests_Off(t *testing.T) {
	t.Setenv("LOGPOND_SOAK_REQTRACE", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srv := &http.Server{}
	if got := soakTraceRequests(srv, ln, slog.New(slog.DiscardHandler)); got != ln || srv.ConnContext != nil {
		t.Fatal("trace should be off")
	}
}

// #228: the runtime sampler reports an interval's own figures.
func TestSoakRuntime_Deltas(t *testing.T) {
	r := newSoakRuntime()
	r.sample()
	// Goroutines that wake each other register scheduling latencies,
	// and two GCs register pauses, in this interval only.
	done := make(chan struct{})
	for range 64 {
		go func() { done <- struct{}{} }()
	}
	for range 64 {
		<-done
	}
	runtime.GC()
	runtime.GC()
	attrs := r.sample()
	m := map[string]any{}
	for i := 0; i+1 < len(attrs); i += 2 {
		m[attrs[i].(string)] = attrs[i+1]
	}
	for _, k := range []string{"sched_lat_p99_us", "gc_pause_max_us", "gc_cycles", "go_user_cpu_ms"} {
		if _, ok := m[k]; !ok {
			t.Fatalf("no %s in %v", k, attrs)
		}
	}
	if m["gc_cycles"].(uint64) < 2 || m["gc_pause_max_us"].(int64) <= 0 || m["sched_lat_max_us"].(int64) <= 0 {
		t.Fatalf("interval should have 2 GCs with pauses and scheduling latencies: %v", m)
	}
	h := hist{counts: []uint64{1, 98, 1}, buckets: []float64{0, 0.001, 0.01, 0.1}}
	if h.quantile(0.5) != 0.01 || h.quantile(1) != 0.1 || h.over(0.01) != 1 {
		t.Fatalf("quantile 0.5 %v, max %v, over %v", h.quantile(0.5), h.quantile(1), h.over(0.01))
	}
}
