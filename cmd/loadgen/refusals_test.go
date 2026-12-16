package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// #144: a disk_full 429 is counted apart from the rate refusals.
func TestSend_SplitsDiskFullFromBackpressure(t *testing.T) {
	codes := []string{"disk_full", "buffer_full", "ingest_busy"}
	i := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":"` + codes[i] + `","message":"x"}}`))
		i++
	}))
	defer srv.Close()
	phase, totals := &stats{}, &stats{}
	for range codes {
		send(context.Background(), srv.Client(), srv.URL, []byte("{}\n"), phase, totals, nil)
	}
	if phase.diskFull.Load() != 1 || phase.backpressure.Load() != 2 || totals.diskFull.Load() != 1 {
		t.Fatalf("disk_full %d, backpressure %d", phase.diskFull.Load(), phase.backpressure.Load())
	}
	var out bytes.Buffer
	phase.report(&out, "burst")
	if !strings.Contains(out.String(), "backpressure_429=2 disk_full_429=1") {
		t.Fatalf("report %q", out.String())
	}
}
