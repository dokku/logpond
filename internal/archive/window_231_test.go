package archive

import (
	"context"
	"testing"
	"time"
)

// TestS3Backend_KeyIsTheWindowNotTheEarliestEvent (#231): a sealed
// segment's catalog time_start is its earliest event, so an old late
// event stored in the window moved the archive's S3 key to that event's
// hour. The key must stay under the window's hour, as the docs promise.
func TestS3Backend_KeyIsTheWindowNotTheEarliestEvent(t *testing.T) {
	dir := t.TempDir()
	body := []byte("late-parquet")
	parquet := writeFile(t, dir, "segment-202605121400.parquet", body)
	fake := newFakeS3()
	b, err := NewS3Backend(S3Options{Client: fake, Bucket: "bkt", Prefix: "logpond/"})
	if err != nil {
		t.Fatalf("backend: %v", err)
	}
	r := ref(t, parquet, sha256Hex(body))
	// The ref as retention builds it from the sealed row: the window
	// 2026-05-12 14:00 holds a late event dated three days earlier.
	r.TimeStart = time.Date(2026, 5, 9, 3, 17, 0, 0, time.UTC)
	r.TimeEnd = time.Date(2026, 5, 12, 14, 59, 0, 0, time.UTC)
	if _, err := b.Archive(context.Background(), r); err != nil {
		t.Fatalf("archive: %v", err)
	}
	want := "bkt/logpond/segments/2026/05/12/14/segment-202605121400.parquet"
	if _, ok := fake.objects[want]; !ok {
		t.Fatalf("expected parquet at %s, have %v", want, mapKeys(fake.objects))
	}
}
