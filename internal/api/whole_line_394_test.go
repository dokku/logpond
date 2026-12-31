package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
)

// logpond_ingest_whole_line_events_total counts the accepted events
// whose message could not be stored apart from the rest of the line
// (#394): written with other escapes, not a string, or absent.
func TestIngest_WholeLineEventsCounted(t *testing.T) {
	srv, _, m := newTestServerWithTokens(t, 1<<20, nil)
	body := `{"message":"splits","n":1}
{"n":2,"message":"splits too \"quoted\""}
{"n":3,"message":"caf\u00e9 written with an escape"}
{"n":4,"message":42}
{"n":5}
not json
`
	req := httptest.NewRequest(http.MethodPost, "/ingest/default", bytes.NewReader([]byte(body)))
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	if n := counterValue(t, m.IngestEventsTotal.WithLabelValues("default")); n != 5 {
		t.Fatalf("accepted %v events, want 5", n)
	}
	if n := counterValue(t, m.IngestWholeLineEventsTotal.WithLabelValues("default")); n != 3 {
		t.Fatalf("whole-line events counted %v, want 3", n)
	}
}
