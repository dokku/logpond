package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// holdSeal starts the seal of the fixture's 14:00 hour and holds it once
// its export has returned, until release (#209).
func (fx *eventsFixture) holdSeal(t *testing.T) (release func(), done <-chan error) {
	t.Helper()
	reached, hold := make(chan struct{}), make(chan struct{})
	var once, lonce sync.Once
	segments.SetSealingTestHooks(fx.mgr, segments.SealingTestHooks{AfterExport: func(string) {
		once.Do(func() { close(reached) })
		<-hold
	}})
	*fx.clock = time.Date(2026, 5, 12, 15, 5, 0, 0, time.UTC)
	ch := make(chan error, 1)
	go func() {
		_, err := fx.mgr.SealOnce(context.Background())
		ch <- err
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the seal did not reach its export")
	}
	return func() { lonce.Do(func() { close(hold) }) }, ch
}

// While the open hour seals, /api/query, /api/query/count, the export
// and /api/events/{id} answer its events with no warning (#209).
func TestSealing209_APIDuringTheSeal(t *testing.T) {
	fx := newEventsFixture(t, nil)
	evs := fx.page(t, "")
	release, done := fx.holdSeal(t)
	defer release()

	rr := fx.do(t, http.MethodPost, "/api/query", `{`+eventsRange+`}`)
	var page queryResponse
	if rr.Code != http.StatusOK || json.Unmarshal(rr.Body.Bytes(), &page) != nil || len(page.Events) != 2 || len(page.Warnings) != 0 {
		t.Fatalf("query during the seal: %d %s", rr.Code, rr.Body)
	}
	rr = fx.do(t, http.MethodPost, "/api/query/count", `{`+eventsRange+`}`)
	var count struct {
		Count    int64        `json:"count"`
		Warnings []warningDTO `json:"warnings"`
	}
	if rr.Code != http.StatusOK || json.Unmarshal(rr.Body.Bytes(), &count) != nil || count.Count != 2 || len(count.Warnings) != 0 {
		t.Fatalf("count during the seal: %d %s", rr.Code, rr.Body)
	}
	rr = exportGet(t, fx.srv, url.Values{"format": {"ndjson"}, "from": {"2026-05-12T14:00:00Z"}, "to": {"2026-05-12T15:00:00Z"}})
	if rr.Code != http.StatusOK || rr.Header().Get("X-Logpond-Warning") != "" {
		t.Fatalf("export during the seal: %d %q %s", rr.Code, rr.Header().Get("X-Logpond-Warning"), rr.Body)
	}
	if n := strings.Count(strings.TrimSpace(rr.Body.String()), "\n") + 1; n != 2 {
		t.Fatalf("export during the seal wrote %d rows, want 2", n)
	}
	rr = fx.do(t, http.MethodGet, "/api/events/"+evs[1].ID, "")
	var ev eventResponse
	if rr.Code != http.StatusOK || json.Unmarshal(rr.Body.Bytes(), &ev) != nil || ev.Message == nil || *ev.Message != "small" {
		t.Fatalf("event during the seal: %d %s", rr.Code, rr.Body)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// busyReads is a sealing-read gate whose pool is always busy.
type busyReads struct{}

func (busyReads) Acquire(context.Context, int64, int) (segments.SealingGrant, error) {
	return segments.SealingGrant{}, query.ErrSealedReadsBusy
}

func (busyReads) AcquireReplay(context.Context, int64, int64) (segments.SealingGrant, bool) {
	return segments.SealingGrant{}, false
}

func (busyReads) ReserveSpill(int64) func() { return func() {} }

// A sealing hour whose reads find the pool busy answers 503
// sealed_reads_busy with Retry-After, as a sealed hour does (#209).
func TestSealing209_APIBusyDuringTheSeal(t *testing.T) {
	fx := newEventsFixture(t, nil)
	fx.mgr.SetSealingReads(busyReads{})
	release, done := fx.holdSeal(t)
	defer release()
	rr := fx.do(t, http.MethodPost, "/api/query/count", `{`+eventsRange+`}`)
	var body errorEnvelope
	if rr.Code != http.StatusServiceUnavailable || json.Unmarshal(rr.Body.Bytes(), &body) != nil ||
		body.Error.Code != "sealed_reads_busy" || rr.Header().Get("Retry-After") == "" {
		t.Fatalf("count on a busy pool during the seal: %d %s", rr.Code, rr.Body)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
