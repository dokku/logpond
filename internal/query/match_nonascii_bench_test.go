package query

import (
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

// nonASCIIBenchEvent is an event of about size bytes of message, built
// like #142's live tail bench (random lowercase words, the message
// again in raw), with words drawn from extra mixed in: one in every
// `every` words.
func nonASCIIBenchEvent(r *rand.Rand, size int, extra []string, every int) ingest.Event {
	var sb strings.Builder
	for w := 0; sb.Len() < size; w++ {
		if len(extra) > 0 && every > 0 && w%every == every-1 {
			sb.WriteString(extra[r.IntN(len(extra))])
		} else {
			for range 6 {
				sb.WriteByte(byte('a' + r.IntN(26)))
			}
		}
		sb.WriteByte(' ')
	}
	msg := sb.String()
	raw, _ := json.Marshal(map[string]any{"timestamp": "2026-01-01T00:00:00Z", "service": "api", "level": "info", "message": msg})
	return ingest.Event{Message: msg, Rest: string(raw)}
}

// BenchmarkSearchNonASCII is #316's cases: a 32KB event, one term,
// none of which match. SetBytes counts message and raw, so MB/s turns
// into cores at 1,000 events a second and C clients as
// C × 1,000 × bytes ÷ (MB/s × 1e6).
func BenchmarkSearchNonASCII(b *testing.B) {
	r := rand.New(rand.NewPCG(316, 1))
	texts := []struct {
		name  string
		extra []string
		every int
	}{
		{"ascii", nil, 0},
		{"turkish", []string{"İstanbul", "Iğdır", "şehir", "çalışıyor", "gün"}, 4},
		{"kelvin", []string{"300K", "Kelvin", "temp"}, 8},
		{"french", []string{"été", "déjà", "où", "garçon", "fenêtre", "élève"}, 3},
		{"russian", []string{"сервер", "запрос", "ответ", "время", "ОШИБКИ", "ошибся"}, 1},
		{"japanese", []string{"サーバー", "リクエスト", "応答", "時間", "エラ", "ラー"}, 1},
	}
	terms := []string{"café", "ошибка", "エラー", "timeout", "kafka", "needle", "needle142"}
	for _, tx := range texts {
		ev := nonASCIIBenchEvent(r, 32768, tx.extra, tx.every)
		for _, term := range terms {
			q := PrepareSearch(`"` + term + `"`)
			if q.Match(ev) != (lowerContains(ev.Message, term) || lowerContains(ev.RawLine(), term)) {
				b.Fatalf("%s/%s: wrong answer", tx.name, term)
			}
			b.Run(tx.name+"/"+term, func(b *testing.B) {
				b.SetBytes(int64(len(ev.Message) + len(ev.RawLine())))
				for range b.N {
					q.Match(ev)
				}
			})
		}
	}
}
