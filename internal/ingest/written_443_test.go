package ingest

import (
	"strings"
	"testing"
)

// #443: a drain is capped by what is written, where a character of an
// attribute can take 6 bytes, or a flush of them writes a transaction
// that cannot be replayed.
func TestDrainBytes443_CountsEncodedAttributes(t *testing.T) {
	const limit = 1 << 20
	for _, ch := range []string{"<", "&", "\x01", "\xff", "\u2028", "\"", "\n", "a", "\u00e9"} {
		b := NewBuffer(1 << 30)
		evs := make([]Event, 64)
		for i := range evs {
			evs[i] = Event{Rest: "r", Attributes: map[string]any{"k" + ch: []any{map[string]any{"v": strings.Repeat(ch, 60_000/len(ch))}}}}
		}
		if err := b.Append(evs); err != nil {
			t.Fatal(err)
		}
		held := b.Bytes()
		for b.Len() > 0 {
			out, _ := b.DrainBytes(1000, limit)
			var written, size int64
			for _, ev := range out {
				written += int64(len(ev.Rest) + len(ev.Message) + len(EncodeAttributes(ev.Attributes)))
				size += EventSize(ev)
			}
			if written > limit {
				t.Errorf("%q: one drain writes %d bytes, over %d", ch, written, limit)
				break
			}
			if held -= size; b.Bytes() != held {
				t.Fatalf("%q: the buffer counts %d bytes, want %d: its own limit is EventSize", ch, b.Bytes(), held)
			}
			if b.Len() > 0 && written < limit/4 {
				t.Errorf("%q: one drain writes only %d bytes of %d", ch, written, limit)
			}
		}
	}
}
