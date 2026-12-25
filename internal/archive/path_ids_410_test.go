package archive

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// #410: neither backend archives or retrieves a segment whose id names
// a path: nothing is uploaded, no script runs and no file is written.
func TestBackends410_RefusePathIDs(t *testing.T) {
	ctx := context.Background()
	body := []byte("payload")
	parquet := writeFile(t, t.TempDir(), "segment.parquet", body)
	ran := filepath.Join(t.TempDir(), "ran")
	script := filepath.Join(t.TempDir(), "archive.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ntouch '"+ran+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	fake := newFakeS3()
	s3b, err := NewS3Backend(S3Options{Client: fake, Bucket: "bkt"})
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string]Backend{"s3": s3b, "script": newBackend(t, script, ScriptOptions{})} {
		r := segRef("x/../../outside", parquet, sha256Hex(body))
		if _, err := b.Archive(ctx, r); err == nil || !strings.Contains(err.Error(), "file name") {
			t.Errorf("%s archive: %v", name, err)
		}
		out := filepath.Join(t.TempDir(), "rehydrated")
		if _, err := b.Retrieve(ctx, r, out); err == nil || !strings.Contains(err.Error(), "file name") {
			t.Errorf("%s retrieve: %v", name, err)
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Errorf("%s retrieve wrote %s: %v", name, out, err)
		}
	}
	if len(fake.objects) != 0 {
		t.Errorf("uploaded %d objects", len(fake.objects))
	}
	if _, err := os.Stat(ran); !os.IsNotExist(err) {
		t.Errorf("the script ran: %v", err)
	}
}
