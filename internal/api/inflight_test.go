package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
)

// newInflightServer returns a test server whose in-flight ingest
// requests are limited to limitBytes of decoded body, with a ring
// buffer large enough never to refuse.
func newInflightServer(t *testing.T, limitBytes int64) (*Server, *ingest.InflightLimiter) {
	t.Helper()
	srv, _ := newTestServer(t, 1<<30)
	srv.inflight = ingest.NewInflightLimiter(limitBytes)
	return srv, srv.inflight
}

// ndjsonOfSize returns NDJSON lines totalling at least n bytes.
func ndjsonOfSize(n int) []byte {
	line := largeEventLine(1000) + "\n"
	return []byte(strings.Repeat(line, n/len(line)+1))
}

func gzipBytes(t *testing.T, b []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	gw := gzip.NewWriter(&out)
	if _, err := gw.Write(b); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return out.Bytes()
}

// waitFor polls cond until it holds or a few seconds pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestIngest_ConcurrentLargeRequests_StayUnderInflightLimit(t *testing.T) {
	body := ndjsonOfSize(1 << 20)[:1<<20]
	// Trim to whole lines so every line parses.
	body = body[:bytes.LastIndexByte(body, '\n')+1]
	// Room for exactly three bodies.
	limit := 3 * int64(len(body))
	srv, lim := newInflightServer(t, limit)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Sample the reserved bytes for the whole test.
	var peak atomic.Int64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			if b := lim.Bytes(); b > peak.Load() {
				peak.Store(b)
			}
			select {
			case <-stop:
				return
			default:
				time.Sleep(100 * time.Microsecond)
			}
		}
	}()

	// Three requests send their headers (with Content-Length) and then
	// stall mid-body, so each holds its reservation.
	type result struct {
		code int
		err  error
	}
	results := make(chan result, 3)
	writers := make([]*io.PipeWriter, 3)
	for i := range writers {
		pr, pw := io.Pipe()
		writers[i] = pw
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/ingest/default", pr)
		if err != nil {
			t.Fatal(err)
		}
		req.ContentLength = int64(len(body))
		req.Header.Set("Content-Type", "application/x-ndjson")
		go func() {
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				results <- result{err: err}
				return
			}
			_ = resp.Body.Close()
			results <- result{code: resp.StatusCode}
		}()
	}
	waitFor(t, "three stalled requests to reserve their bodies", func() bool {
		return lim.Bytes() == limit
	})

	// A fourth request does not fit: 429 before its body is read.
	resp, err := http.Post(ts.URL+"/ingest/default", "application/x-ndjson", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("fourth request: status %d, want 429", resp.StatusCode)
	}
	if got := resp.Header.Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After: got %q", got)
	}
	var env errorEnvelope
	_ = json.NewDecoder(resp.Body).Decode(&env)
	_ = resp.Body.Close()
	if env.Error.Code != "ingest_busy" {
		t.Errorf("error code: got %q, want ingest_busy", env.Error.Code)
	}

	// A small request still does not fit while the limit is used up.
	resp, err = http.Post(ts.URL+"/ingest/default", "application/x-ndjson",
		strings.NewReader(`{"message":"small"}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Errorf("small request at the limit: status %d, want 429", resp.StatusCode)
	}

	// Let the stalled requests finish; all three are accepted.
	var wg sync.WaitGroup
	for _, pw := range writers {
		wg.Add(1)
		go func(pw *io.PipeWriter) {
			defer wg.Done()
			_, _ = pw.Write(body)
			_ = pw.Close()
		}(pw)
	}
	wg.Wait()
	for range writers {
		r := <-results
		if r.err != nil {
			t.Fatalf("stalled request: %v", r.err)
		}
		if r.code != http.StatusAccepted {
			t.Errorf("stalled request: status %d, want 202", r.code)
		}
	}
	close(stop)
	<-sampled

	if got := peak.Load(); got > limit {
		t.Errorf("peak in-flight bytes %d over the %d limit", got, limit)
	}
	waitFor(t, "reservations to be released", func() bool { return lim.Bytes() == 0 })

	// With the limit free again, the same request is accepted.
	resp, err = http.Post(ts.URL+"/ingest/default", "application/x-ndjson", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("after release: status %d, want 202", resp.StatusCode)
	}
}

func TestIngest_Gzip_GrowsReservation(t *testing.T) {
	srv, lim := newInflightServer(t, 8<<20)
	plain := ndjsonOfSize(2 << 20)
	rr := postIngestRaw(srv, "default", "application/x-ndjson", "gzip", gzipBytes(t, plain))
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status: %d body=%s", rr.Code, rr.Body)
	}
	var resp struct{ Accepted, Skipped int }
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if want := bytes.Count(plain, []byte{'\n'}); resp.Accepted != want || resp.Skipped != 0 {
		t.Errorf("counts: %+v, want %d accepted", resp, want)
	}
	if got := lim.Bytes(); got != 0 {
		t.Errorf("bytes held after the request: %d", got)
	}
}

func TestIngest_Gzip_429WhenDecodedBodyOutgrowsLimit(t *testing.T) {
	srv, lim := newInflightServer(t, 1<<20)
	// Another request holds half the limit.
	other := lim.Reserve()
	if !other.Grow(512 << 10) {
		t.Fatal("seed reservation refused")
	}
	defer other.Release()

	// Compresses to a few KB, decodes to 2MB: the reservation grows
	// while reading and runs into the limit.
	rr := postIngestRaw(srv, "default", "application/x-ndjson", "gzip", gzipBytes(t, ndjsonOfSize(2<<20)))
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("status: %d body=%s", rr.Code, rr.Body)
	}
	if got := rr.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After: got %q", got)
	}
	mustErrorCode(t, rr, "ingest_busy")
	if got := lim.Bytes(); got != 512<<10 {
		t.Errorf("bytes held after the refused request: %d, want only the other request's %d", got, 512<<10)
	}

	// A small gzip body still fits next to the other request.
	small := gzipBytes(t, []byte(`{"message":"small"}`+"\n"))
	rr = postIngestRaw(srv, "default", "application/x-ndjson", "gzip", small)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("small gzip: status %d body=%s", rr.Code, rr.Body)
	}
}

func TestIngest_OversizeRequest_AcceptedWhenAlone(t *testing.T) {
	// A limit smaller than one request still serves it on its own, for
	// both a known Content-Length and a gzip body.
	srv, lim := newInflightServer(t, 256<<10)
	plain := ndjsonOfSize(1 << 20)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest/default", bytes.NewReader(plain))
	req.Header.Set("Content-Type", "application/x-ndjson")
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("identity: status %d body=%s", rr.Code, rr.Body)
	}

	rr = postIngestRaw(srv, "default", "application/x-ndjson", "gzip", gzipBytes(t, plain))
	if rr.Code != http.StatusAccepted {
		t.Fatalf("gzip: status %d body=%s", rr.Code, rr.Body)
	}

	// Not while another request holds part of the limit.
	other := lim.Reserve()
	other.Grow(1)
	defer other.Release()
	rr = postIngestRaw(srv, "default", "application/x-ndjson", "gzip", gzipBytes(t, plain))
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("oversize next to another request: status %d", rr.Code)
	}
}

func TestIngest_SmallRequests_UnchangedUnderLimit(t *testing.T) {
	srv, lim := newInflightServer(t, 32<<20)
	body := `{"timestamp":"2026-05-12T14:32:01Z","level":"info","message":"a"}` + "\r\n\n" +
		`not json` + "\n" +
		`{"timestamp":"2026-05-12T14:32:02Z","level":"warn","message":"b"}`
	// Known Content-Length (strings.Reader) and unknown (NopCloser).
	for _, known := range []bool{true, false} {
		rr := httptest.NewRecorder()
		var rd io.Reader = strings.NewReader(body)
		if !known {
			rd = io.NopCloser(rd)
		}
		req := httptest.NewRequest(http.MethodPost, "/ingest/default", rd)
		req.Header.Set("Content-Type", "application/x-ndjson")
		srv.Handler().ServeHTTP(rr, req)
		if rr.Code != http.StatusAccepted {
			t.Fatalf("known=%v: status %d body=%s", known, rr.Code, rr.Body)
		}
		var resp struct{ Accepted, Skipped int }
		_ = json.Unmarshal(rr.Body.Bytes(), &resp)
		if resp.Accepted != 2 || resp.Skipped != 1 {
			t.Errorf("known=%v: counts %+v, want 2 accepted 1 skipped", known, resp)
		}
		if got := lim.Bytes(); got != 0 {
			t.Errorf("known=%v: bytes held after the request: %d", known, got)
		}
	}
}

func TestIngest_ContentLengthOverCap_413WithoutReading(t *testing.T) {
	srv, lim := newInflightServer(t, 1<<20)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest/default", strings.NewReader("{}"))
	req.ContentLength = maxDecompressedBody + 1
	req.Header.Set("Content-Type", "application/x-ndjson")
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status: %d", rr.Code)
	}
	mustErrorCode(t, rr, "payload_too_large")
	if got := lim.Bytes(); got != 0 {
		t.Errorf("bytes held: %d", got)
	}
}

func TestNextLine(t *testing.T) {
	body := []byte("a\r\nb\n\n\rc\r\nd\r")
	var got []string
	for rest := body; len(rest) > 0; {
		var line []byte
		line, rest = nextLine(rest)
		got = append(got, string(line))
	}
	want := []string{"a", "b", "", "\rc", "d\r"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("lines: got %q, want %q", got, want)
	}
}
