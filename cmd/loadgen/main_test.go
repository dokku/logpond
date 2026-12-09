package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func decodeLines(t *testing.T, body []byte) [][]byte {
	t.Helper()
	if !bytes.HasSuffix(body, []byte("\n")) {
		t.Fatalf("body does not end with a newline")
	}
	lines := bytes.Split(bytes.TrimSuffix(body, []byte("\n")), []byte("\n"))
	for _, line := range lines {
		var ev map[string]any
		if err := json.Unmarshal(line, &ev); err != nil {
			t.Fatalf("line is not JSON: %v: %s", err, line)
		}
		for _, k := range []string{"timestamp", "service", "level", "host", "message", "user_id", "duration_ms"} {
			if _, ok := ev[k]; !ok {
				t.Fatalf("line has no %q: %s", k, line)
			}
		}
	}
	return lines
}

// fillers returns each line's message filler.
func fillers(t *testing.T, lines [][]byte) []string {
	t.Helper()
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		var ev struct {
			Message string `json:"message"`
		}
		if err := json.Unmarshal(line, &ev); err != nil {
			t.Fatal(err)
		}
		_, filler, ok := strings.Cut(ev.Message, " filler=")
		if !ok {
			t.Fatalf("message has no filler: %s", ev.Message)
		}
		out = append(out, filler)
	}
	return out
}

func TestBatchEventBytes(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		for _, size := range []int{1024, 500, 32 * 1024} {
			g := newEventGenerator(1, size, 0, fixed, 8, "info,warn")
			// Enough events for the sequence number to change width.
			for range 3 {
				lines := decodeLines(t, g.batch(50))
				if len(lines) != 50 {
					t.Fatalf("got %d lines, want 50", len(lines))
				}
				for _, line := range lines {
					if len(line) != size {
						t.Fatalf("fixed=%v event-bytes %d: line is %d bytes: %s", fixed, size, len(line), line)
					}
				}
			}
		}
	}
}

func TestBatchEventBytesTooSmall(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		g := newEventGenerator(1, 10, 0, fixed, 8, "info")
		for _, f := range fillers(t, decodeLines(t, g.batch(5))) {
			if f != "" {
				t.Fatalf("fixed=%v: expected an empty filler, got %q", fixed, f)
			}
		}
	}
}

func TestBatchRandomFiller(t *testing.T) {
	g := newEventGenerator(1, 1024, 0, false, 8, "info")
	if got := g.sizeLabel(); got != "event_bytes=1024 filler=random" {
		t.Fatalf("sizeLabel = %q", got)
	}
	seen := map[string]bool{}
	for _, f := range fillers(t, decodeLines(t, g.batch(50))) {
		if seen[f] {
			t.Fatalf("filler repeated: %q", f)
		}
		seen[f] = true
		if strings.Count(f, " ") < 50 {
			t.Fatalf("filler is not words: %q", f)
		}
	}
}

func TestBatchFixedFiller(t *testing.T) {
	g := newEventGenerator(1, 1024, 0, true, 8, "info")
	if got := g.sizeLabel(); got != "event_bytes=1024 filler=fixed" {
		t.Fatalf("sizeLabel = %q", got)
	}
	// The numeric fields vary in width, so each filler is cut to a
	// different length, but all are prefixes of the one filler.
	for _, f := range fillers(t, decodeLines(t, g.batch(20))) {
		if !bytes.HasPrefix(g.msgFiller, []byte(f)) {
			t.Fatalf("fixed filler %q is not a prefix of %q", f, g.msgFiller)
		}
	}
}

func TestBatchMessageBytes(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		g := newEventGenerator(1, 1024, 300, fixed, 8, "info")
		if got := g.sizeLabel(); !strings.HasPrefix(got, "message_bytes=300 ") {
			t.Fatalf("sizeLabel = %q", got)
		}
		for _, f := range fillers(t, decodeLines(t, g.batch(5))) {
			if len(f) != 300 {
				t.Fatalf("fixed=%v: filler is %d bytes, want 300", fixed, len(f))
			}
		}
	}
}
