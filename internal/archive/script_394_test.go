package archive

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// LOGPOND_MANIFEST_VERSION is the version of the manifest an invocation
// is about (#394): 1 for a version 1 segment's archive and retrieve, 2
// for a version 2 segment's, and the newest Logpond writes when the
// invocation has no manifest (a verify).
func TestScript_ManifestVersionFollowsTheManifest(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "versions.log")
	script := filepath.Join(dir, "versions.sh")
	body := `#!/usr/bin/env bash
if [ "$2" = "--probe" ]; then exit 0; fi
echo "$1 $LOGPOND_MANIFEST_VERSION" >> ` + log + `
if [ "$1" = "retrieve" ]; then exit 1; fi
exit 0
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	be := newBackend(t, script, ScriptOptions{})
	ctx := context.Background()
	for _, schema := range []int{0, 2} {
		parquet, sha := writeFakeParquet(t, t.TempDir(), "seg-394", "x")
		ref := segRef("seg-394", parquet, sha)
		ref.SchemaVersion = schema
		if _, err := be.Archive(ctx, ref); err != nil {
			t.Fatalf("archive, schema %d: %v", schema, err)
		}
		// The script fails the retrieve; only its environment matters.
		_, _ = be.Retrieve(ctx, ref, t.TempDir())
	}
	if _, err := be.Verify(ctx, []string{"seg-394"}); err != nil {
		t.Fatalf("verify: %v", err)
	}
	got, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	want := "archive 1\nretrieve 1\narchive 2\nretrieve 2\nverify 2\n"
	if string(got) != want {
		t.Fatalf("manifest versions:\n%s\nwant:\n%s", got, strings.TrimSpace(want))
	}
}
