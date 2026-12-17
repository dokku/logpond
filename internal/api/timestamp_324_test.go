package api

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	dto "github.com/prometheus/client_model/go"
)

// TestIngest_TimestampUnitsAndOutOfRange checks #324 through the ingest
// handler: a nanosecond timestamp is read as nanoseconds, a value no
// unit can store is accepted with the ingest time, and
// logpond_ingest_timestamp_out_of_range_total counts it.
func TestIngest_TimestampUnitsAndOutOfRange(t *testing.T) {
	srv, buf := newTestServer(t, 1<<20)
	body := `{"timestamp":1715524321123456789,"message":"ns"}` + "\n" +
		`{"timestamp":1e300,"message":"far"}` + "\n" +
		`{"timestamp":99999999999999999999,"message":"too big"}`
	rr := postIngest(srv, "default", "application/x-ndjson", "", body)
	if rr.Code != 202 {
		t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	var resp struct{ Accepted, Skipped int }
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Accepted != 3 || resp.Skipped != 0 {
		t.Fatalf("counts %+v", resp)
	}
	events := buf.Drain(10)
	if len(events) != 3 {
		t.Fatalf("buffered %d events", len(events))
	}
	if want := time.Unix(0, 1715524321123456789); !events[0].Timestamp.Equal(want) {
		t.Errorf("ns timestamp %v, want %v", events[0].Timestamp, want.UTC())
	}
	for _, ev := range events[1:] {
		if !ingest.Storable(ev.Timestamp) || ev.Attributes[ingest.TimestampOutOfRangeAttribute] != true {
			t.Errorf("event %q: timestamp %v, attributes %v", ev.Message, ev.Timestamp, ev.Attributes)
		}
	}
	var m dto.Metric
	if err := srv.metrics.IngestTimestampOutOfRangeTotal.WithLabelValues("default").Write(&m); err != nil {
		t.Fatal(err)
	}
	if got := m.GetCounter().GetValue(); got != 2 {
		t.Errorf("logpond_ingest_timestamp_out_of_range_total %v, want 2", got)
	}
}
