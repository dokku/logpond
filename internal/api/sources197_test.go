package api

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/metrics"
)

// #197: while reloads swap between a config where source s needs token
// t and one without s, a request with no token is refused in both, so
// any 202 means a request paired one config's extractor with the
// other's (empty) tokens. Meant to be run with -race:
//
//	go test -race ./internal/api -run TestSetSources_NoTokenlessWindow -count=1
func TestSetSources_NoTokenlessWindow(t *testing.T) {
	buf := ingest.NewBuffer(1 << 30)
	srv := New(Options{
		Logger:  slog.New(slog.DiscardHandler),
		Buffer:  buf,
		Metrics: metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
	})
	withS := map[string]*ingest.Extractor{"s": ingest.NewExtractor(ingest.SourceSpec{Name: "s"})}
	tokens := map[string][]string{"s": {"t"}}
	none := map[string]*ingest.Extractor{}

	stop := make(chan struct{})
	var swapper sync.WaitGroup
	swapper.Add(1)
	go func() {
		defer swapper.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			srv.SetSources(ingesttoken.StaticPublished(withS, tokens))
			srv.SetSources(ingesttoken.StaticPublished(none, nil))
		}
	}()

	const workers, perWorker = 8, 2000
	var wg sync.WaitGroup
	var mu sync.Mutex
	got := map[int]int{}
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				rr := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/ingest/s", strings.NewReader(`{"message":"x"}`))
				req.Header.Set("Content-Type", "application/x-ndjson")
				srv.Handler().ServeHTTP(rr, req)
				mu.Lock()
				got[rr.Code]++
				mu.Unlock()
				buf.Drain(100)
			}
		}()
	}
	wg.Wait()
	close(stop)
	swapper.Wait()

	for code, n := range got {
		if code != http.StatusUnauthorized && code != http.StatusNotFound {
			t.Errorf("%d requests got %d; only 401 and 404 are allowed", n, code)
		}
	}
}
