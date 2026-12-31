package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// TestIngest_RefusedRowSetAside is #326's done-when with a real segment:
// a row the appender refuses for good (a timestamp past year 294246, put
// straight into the buffer since Extract no longer produces one) is set
// aside in the dead-letter folder with its metric and log line, the rest
// of its batch is stored, and a later batch is stored too.
func TestIngest_RefusedRowSetAside(t *testing.T) {
	h := newUTF8Harness(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	mgr := h.manager(slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = mgr.Close() })
	m := metrics.New(metrics.Options{})
	buf := ingest.NewBuffer(64 << 20)
	fanout := ingest.NewFanout()
	fl := newIngestFlusher(buf, mgr, fanout, m, logger, limits.FlushBatch{})
	fl.SetDeadLetter(newDeadLetter(h.dir, m, logger))
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { fl.Run(ctx); close(done) }()

	batch := []ingest.Event{
		{Timestamp: h.clock, Source: "default", Message: "one", Rest: `{"msg":"one"}`},
		{Timestamp: time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC), Source: "default", Message: "far", Rest: `{"msg":"far","ts":9e15}`},
		{Timestamp: h.clock, Source: "default", Message: "two", Rest: `{"msg":"two"}`},
	}
	if err := buf.Append(batch); err != nil {
		t.Fatal(err)
	}
	waitRows := func(n int) {
		deadline := time.Now().Add(time.Minute)
		for time.Now().Before(deadline) {
			rows, ok, _ := mgr.QueryActive(context.Background(), mgr.SegmentID(h.clock), "SELECT 1")
			if ok {
				_ = rows.Close()
				if len(h.storedRaw(mgr)) >= n {
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("stored %v, want %d rows", h.storedRaw(mgr), n)
	}
	waitRows(2)
	if err := buf.Append([]ingest.Event{{Timestamp: h.clock, Source: "default", Message: "later", Rest: `{"msg":"later"}`}}); err != nil {
		t.Fatal(err)
	}
	waitRows(3)
	stop()
	<-done

	if got := strings.Join(h.storedRaw(mgr), ","); got != `{"msg":"later"},{"msg":"one"},{"msg":"two"}` {
		t.Fatalf("stored %s", got)
	}
	if n := metricValue(t, m.IngestEventsDeadletteredTotal.WithLabelValues("conversion")); n != 1 {
		t.Fatalf("deadlettered_total{reason=conversion} = %v, want 1", n)
	}
	if n := metricValue(t, m.IngestEventsDroppedTotal); n != 0 {
		t.Fatalf("dropped_total = %v", n)
	}
	if n := metricValue(t, m.IngestDeadletterBytes); n <= 0 {
		t.Fatalf("deadletter_bytes = %v", n)
	}
	files, _ := filepath.Glob(filepath.Join(h.dir, "ingest-deadletter", "*.ndjson"))
	if len(files) != 1 {
		t.Fatalf("dead-letter files %v", files)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"raw":"{\"msg\":\"far\",\"ts\":9e15}"`) || !strings.Contains(string(data), `"reason":"conversion"`) {
		t.Fatalf("dead letter %s", data)
	}
	if !strings.Contains(logs.String(), "set aside events the segment refuses for good") {
		t.Fatalf("no log line: %s", logs.String())
	}
}

// metricValue reads a counter or gauge.
func metricValue(t *testing.T, c interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	if m.Counter != nil {
		return m.Counter.GetValue()
	}
	return m.Gauge.GetValue()
}
