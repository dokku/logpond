package ingest

import (
	"strings"
	"testing"
	"time"
)

// benchLine is a 1KB NDJSON line shaped like the soak's events.
func benchLine(filler string) []byte {
	head := `{"timestamp":"2026-05-12T14:32:01.123Z","level":"info","service":"api","host":"web-1","request_id":"7f3a9c2e","status":200,"message":"`
	tail := `"}`
	pad := 1024 - len(head) - len(tail)
	msg := strings.Repeat(filler, pad/len(filler)+1)[:pad]
	return []byte(head + msg + tail)
}

var benchSink string

// BenchmarkRawCopy compares the raw line's copy before #323 (string)
// with validUTF8, which adds a utf8.Valid scan, on the same 1KB line.
func BenchmarkRawCopy(b *testing.B) {
	line := benchLine("lorem ipsum dolor sit amet ")
	b.Run("string", func(b *testing.B) {
		b.SetBytes(int64(len(line)))
		for b.Loop() {
			benchSink = string(line)
		}
	})
	b.Run("validUTF8", func(b *testing.B) {
		b.SetBytes(int64(len(line)))
		for b.Loop() {
			benchSink = validUTF8(line)
		}
	})
}

// BenchmarkExtract measures one 1KB line through Extract (#323): valid
// is the hot path every line takes; invalid holds one bad byte.
func BenchmarkExtract(b *testing.B) {
	e := NewExtractor(defaultSource)
	e.Now = func() time.Time { return time.Unix(0, 0) }
	valid := benchLine("lorem ipsum dolor sit amet ")
	invalid := append([]byte(nil), valid...)
	invalid[len(invalid)-10] = 0xff
	for _, tc := range []struct {
		name string
		line []byte
	}{{"valid", valid}, {"invalid", invalid}} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(tc.line)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := e.Extract(tc.line); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
