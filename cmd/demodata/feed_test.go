package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestRunFeed_PostsNDJSON(t *testing.T) {
	var (
		mu     sync.Mutex
		paths  []string
		events int
		bad    []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		paths = append(paths, r.URL.Path)
		if r.Method != http.MethodPost {
			bad = append(bad, "method "+r.Method)
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/x-ndjson" {
			bad = append(bad, "content-type "+ct)
		}
		if auth := r.Header.Get("Authorization"); auth != "Bearer secret" {
			bad = append(bad, "authorization "+auth)
		}
		sc := bufio.NewScanner(r.Body)
		for sc.Scan() {
			var ev map[string]any
			if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
				bad = append(bad, "invalid json: "+sc.Text())
				continue
			}
			ts, err := time.Parse(time.RFC3339Nano, ev["timestamp"].(string))
			if err != nil || time.Since(ts) > time.Minute || time.Until(ts) > time.Second {
				bad = append(bad, "timestamp not current: "+sc.Text())
			}
			events++
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	res, err := runFeed(context.Background(), feedOptions{
		URL:      srv.URL + "/",
		Source:   "app",
		Token:    "secret",
		Rate:     50,
		Interval: 20 * time.Millisecond,
		Duration: 150 * time.Millisecond,
		Seed:     1,
		Logger:   quietLogger(),
	})
	if err != nil {
		t.Fatalf("runFeed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bad) > 0 {
		t.Fatalf("bad requests: %v", bad)
	}
	if res.Requests == 0 || res.Events == 0 {
		t.Fatalf("result = %+v, want requests and events", res)
	}
	if res.Failures != 0 {
		t.Errorf("failures = %d, want 0", res.Failures)
	}
	if res.Events != events {
		t.Errorf("result events = %d, server saw %d", res.Events, events)
	}
	for _, p := range paths {
		if p != "/ingest/app" {
			t.Fatalf("posted to %q, want /ingest/app", p)
		}
	}
}

func TestRunFeed_CountsBatchInFlightAtDeadline(t *testing.T) {
	var (
		mu     sync.Mutex
		events int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sc := bufio.NewScanner(r.Body)
		n := 0
		for sc.Scan() {
			n++
		}
		mu.Lock()
		events += n
		mu.Unlock()
		// Answer only after the feed's Duration has elapsed.
		time.Sleep(60 * time.Millisecond)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	res, err := runFeed(context.Background(), feedOptions{
		URL:      srv.URL,
		Source:   "app",
		Rate:     100,
		Interval: 10 * time.Millisecond,
		Duration: 20 * time.Millisecond,
		Seed:     1,
		Logger:   quietLogger(),
	})
	if err != nil {
		t.Fatalf("runFeed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if res.Requests != 1 || res.Failures != 0 {
		t.Fatalf("result = %+v, want one successful request", res)
	}
	if res.Events == 0 || res.Events != events {
		t.Errorf("result events = %d, server saw %d", res.Events, events)
	}
}

func TestRunFeed_CountsFailuresAndKeepsGoing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	res, err := runFeed(context.Background(), feedOptions{
		URL:      srv.URL,
		Source:   "default",
		Rate:     100,
		Interval: 20 * time.Millisecond,
		Duration: 100 * time.Millisecond,
		Logger:   quietLogger(),
	})
	if err != nil {
		t.Fatalf("runFeed: %v", err)
	}
	if res.Requests < 2 || res.Failures != res.Requests || res.Events != 0 {
		t.Fatalf("result = %+v, want every request counted as a failure", res)
	}
}

func TestRunFeed_RejectsZeroRate(t *testing.T) {
	if _, err := runFeed(context.Background(), feedOptions{URL: "http://x", Source: "s"}); err == nil {
		t.Fatal("want error for zero rate")
	}
}
