package api

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5/middleware"
)

// timeIngest wraps the ingest handler so every request, including the
// ones rejected before the body is read (401, 404, 415, 413, 429), is
// recorded in logpond_ingest_request_duration_seconds by status code.
func (s *Server) timeIngest(next http.HandlerFunc) http.HandlerFunc {
	if s.metrics == nil {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next(ww, r)
		code := ww.Status()
		if code == 0 {
			code = http.StatusOK
		}
		s.metrics.ObserveIngestRequest(code, time.Since(start))
	}
}
