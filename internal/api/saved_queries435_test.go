package api

import (
	"net/http"
	"testing"
	"time"
)

// #435: freezing a range keeps times that can be read again, also where
// UTC would leave the years RFC 3339 holds.
func TestSavedQueries435_FrozenTimesReadAgain(t *testing.T) {
	srv := newSavedQueryServer(t)
	const from, to = "0000-01-01T00:00:00+23:59", "9999-12-31T23:59:59-23:59"
	rr := doSavedQuery(t, srv, http.MethodPost, "/api/saved-queries",
		`{"name":"far","freeze_times":true,"query":{"time_range":{"from":"`+from+`","to":"`+to+`"},"q":""}}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("status %d body=%s", rr.Code, rr.Body)
	}
	tr := listSavedQueries(t, srv).SavedQueries[0].Query.TimeRange
	if tr != (savedTimeRange{From: from, To: to}) {
		t.Errorf("time_range = %+v", tr)
	}
	for _, s := range []string{tr.From, tr.To} {
		if _, err := parseSavedTime(s, time.Now()); err != nil {
			t.Error(err)
		}
	}
}
