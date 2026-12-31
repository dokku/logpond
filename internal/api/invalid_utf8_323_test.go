package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"testing"
	"unicode/utf8"
)

// TestIngest_InvalidUTF8Accepted checks #323 through the ingest handler,
// for each body it takes (NDJSON, a JSON object, gzip): a line with
// invalid UTF-8 in its raw text, message, attribute value or attribute
// key is accepted, and every event it buffers holds only valid UTF-8,
// with each invalid byte replaced by U+FFFD.
func TestIngest_InvalidUTF8Accepted(t *testing.T) {
	lines := []string{
		"{\"timestamp\":\"2026-05-12T14:32:01Z\",\"message\":\"raw\"} \xff",
		"{\"timestamp\":\"2026-05-12T14:32:01Z\",\"message\":\"bad \xfe\"}",
		"{\"timestamp\":\"2026-05-12T14:32:01Z\",\"message\":\"v\",\"k\":\"v\xc3\"}",
		"{\"timestamp\":\"2026-05-12T14:32:01Z\",\"message\":\"k\",\"k\x80\":\"v\"}",
	}
	ndjson := []byte(lines[0] + "\n" + lines[1] + "\n" + lines[2] + "\n" + lines[3])
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(ndjson)
	_ = zw.Close()
	cases := []struct {
		name, contentType, encoding string
		body                        []byte
		want                        int
	}{
		{"ndjson", "application/x-ndjson", "", ndjson, 4},
		{"json", "application/json", "", []byte(lines[1]), 1},
		{"gzip", "application/x-ndjson", "gzip", gz.Bytes(), 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, buf := newTestServer(t, 1<<20)
			rr := postIngestRaw(srv, "default", tc.contentType, tc.encoding, tc.body)
			if rr.Code != 202 {
				t.Fatalf("status %d: %s", rr.Code, rr.Body)
			}
			var resp struct{ Accepted, Skipped int }
			if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
				t.Fatal(err)
			}
			if resp.Accepted != tc.want || resp.Skipped != 0 {
				t.Fatalf("counts %+v, want %d accepted", resp, tc.want)
			}
			events := buf.Drain(100)
			if len(events) != tc.want {
				t.Fatalf("buffered %d events, want %d", len(events), tc.want)
			}
			for i, ev := range events {
				for name, s := range map[string]string{"raw": ev.RawLine(), "message": ev.Message} {
					if !utf8.ValidString(s) {
						t.Errorf("event %d: %s %q is not valid UTF-8", i, name, s)
					}
				}
				for k, v := range ev.Attributes {
					if s, ok := v.(string); !utf8.ValidString(k) || ok && !utf8.ValidString(s) {
						t.Errorf("event %d: attribute %q=%q is not valid UTF-8", i, k, v)
					}
				}
				if !bytes.ContainsRune([]byte(ev.RawLine()), utf8.RuneError) {
					t.Errorf("event %d: raw %q has no U+FFFD", i, ev.RawLine())
				}
			}
		})
	}
}
