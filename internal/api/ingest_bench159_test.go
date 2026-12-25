package api

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
)

// BenchmarkIngestHandler159 posts a 100-line batch through the ingest
// handler. #159 changes how the extractors are built and published, not
// the handler, so this guards the request path against a slowdown.
func BenchmarkIngestHandler159(b *testing.B) {
	buf := ingest.NewBuffer(1 << 30)
	extractors := map[string]*ingest.Extractor{"s": ingest.NewExtractor(ingest.SourceSpec{Name: "s", Extract: map[string][]string{
		"timestamp": {"timestamp", "ts"},
		"level":     {"level", "severity"},
		"message":   {"message", "msg"},
		"service":   {"service", "app"},
		"host":      {"host", "hostname"},
	}})}
	srv := New(Options{Buffer: buf, Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
		IngestAuth: ingesttoken.StaticPublished(extractors, nil)})
	h := srv.Handler()
	var body bytes.Buffer
	for i := range 100 {
		fmt.Fprintf(&body, `{"ts":"2026-01-02T03:04:05Z","severity":"warn","msg":"request %d done in 12ms","app":"api","hostname":"node-%d","status":200,"path":"/orders/%d"}`+"\n", i, i%4, i)
	}
	payload := body.Bytes()
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		req := httptest.NewRequest(http.MethodPost, "/ingest/s", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/x-ndjson")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusAccepted {
			b.Fatalf("ingest = %d %s", w.Code, w.Body)
		}
		if got := len(buf.Drain(200)); got != 100 {
			b.Fatalf("buffered %d events", got)
		}
	}
}
