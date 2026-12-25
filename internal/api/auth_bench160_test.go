package api

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/dokku/logpond/internal/ingesttoken"
)

// BenchmarkIngestAuthCheck measures the per-request ingest auth check
// (#160) with 1, 10 and 100 tokens on the source, the bearer being the
// last one. The parallel variant has every goroutine send one hot
// token, so Touch contention shows; run it with -cpu 1,8.
func BenchmarkIngestAuthCheck(b *testing.B) {
	for _, n := range []int{1, 10, 100} {
		tokens := make([]string, n)
		for i := range tokens {
			tokens[i] = fmt.Sprintf("lpk_live_bench%028d", i)
		}
		sa := ingesttoken.StaticPublished(nil, map[string][]string{"s": tokens}).Auth.Source("s")
		a := newAuthChecker(slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
		req := httptest.NewRequest(http.MethodPost, "/ingest/s", nil)
		req.Header.Set("Authorization", "Bearer "+tokens[n-1])
		w := httptest.NewRecorder()
		b.Run(fmt.Sprintf("tokens=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if !a.check(w, req, "s", sa) {
					b.Fatal("refused")
				}
			}
		})
		b.Run(fmt.Sprintf("tokens=%d/parallel", n), func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				w := httptest.NewRecorder()
				for pb.Next() {
					if !a.check(w, req, "s", sa) {
						b.Fatal("refused")
					}
				}
			})
		})
	}
}
