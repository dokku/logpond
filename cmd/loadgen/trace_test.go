package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// #228: progress lines carry the percentiles of their own interval
// beside the run's cumulative ones.
func TestReportInterval_CoversOnlyTheInterval(t *testing.T) {
	s := &stats{}
	for range 100 {
		s.recordLatency(100 * time.Millisecond)
	}
	var out bytes.Buffer
	s.reportInterval(&out, "run:progress")
	if !strings.Contains(out.String(), "win_requests=100 win_p50=100ms") {
		t.Fatalf("first interval %q", out.String())
	}
	for range 10 {
		s.recordLatency(time.Millisecond)
	}
	out.Reset()
	s.reportInterval(&out, "run:progress")
	line := out.String()
	if !strings.Contains(line, "p50=100ms") {
		t.Fatalf("cumulative p50 should stay 100ms: %q", line)
	}
	if !strings.Contains(line, "win_requests=10 win_p50=1ms win_p95=1ms win_p99=1ms win_max=1ms") {
		t.Fatalf("second interval %q", line)
	}
	out.Reset()
	s.reportInterval(&out, "run:progress")
	if !strings.Contains(out.String(), "win_requests=0 win_p50=0s") {
		t.Fatalf("empty interval %q", out.String())
	}
}

// #228: -trace-file writes a line per request with its phases, and
// -idle-conns keeps every worker's connection.
func TestSend_TraceFile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"skipped":0}`))
	}))
	defer srv.Close()
	var buf bytes.Buffer
	tr := newTracer(&buf)
	client := newClient(flags{HTTPTimeout: 5 * time.Second, IdleConns: 8})
	phase, totals := &stats{}, &stats{}
	body := []byte("{}\n")
	for range 3 {
		send(context.Background(), client, srv.URL, body, phase, totals, tr)
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&buf).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 {
		t.Fatalf("got %d rows, want header + 3", len(rows))
	}
	col := map[string]int{}
	for i, name := range rows[0] {
		col[name] = i
	}
	for i, row := range rows[1:] {
		if row[col["status"]] != "202" || row[col["body_bytes"]] != "3" {
			t.Fatalf("row %d: %v", i, row)
		}
		reused := row[col["reused"]] == "1"
		if reused != (i > 0) {
			t.Fatalf("row %d reused=%v", i, reused)
		}
		connect := row[col["connect_done_us"]]
		if (connect == "-1") != (i > 0) {
			t.Fatalf("row %d connect_done_us=%s", i, connect)
		}
		for _, c := range []string{"got_conn_us", "wrote_request_us", "first_byte_us", "latency_us", "local_port"} {
			if n, err := strconv.ParseInt(row[col[c]], 10, 64); err != nil || n < 0 {
				t.Fatalf("row %d %s=%q", i, c, row[col[c]])
			}
		}
	}
	if tp := client.Transport.(*http.Transport); tp.MaxIdleConnsPerHost != 8 {
		t.Fatalf("MaxIdleConnsPerHost %d", tp.MaxIdleConnsPerHost)
	}
	if c := newClient(flags{}); c.Transport != nil {
		t.Fatalf("-idle-conns 0 should keep the default transport")
	}
}
