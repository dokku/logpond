package archive

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// #435: a segment archived to S3 before the fix, with an event dated
// 0001-01-01T00:00:00Z, is retrieved. The manifest is the one Logpond
// has always written for it.
func TestS3Backend435_RetrievesUnsetTime(t *testing.T) {
	dir, body := t.TempDir(), []byte("hello-parquet")
	r := ref(t, writeFile(t, dir, "segment-202605121400.parquet", body), sha256Hex(body))
	r.TimeStart = time.Time{}
	b, err := NewS3Backend(S3Options{Client: newFakeS3(), Bucket: "bkt"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := b.Archive(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	r.S3URL = res.S3URL
	got, err := b.Retrieve(context.Background(), r, filepath.Join(dir, "out"))
	if err != nil || !got.Manifest.TimeStart.IsZero() || !got.Manifest.TimeEnd.Equal(r.TimeEnd) {
		t.Fatalf("retrieve: %+v %v", got.Manifest, err)
	}
}
