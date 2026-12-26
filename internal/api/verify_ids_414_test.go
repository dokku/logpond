package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
)

// #414: a verify runs the script for ids in the catalog only, in any
// state, each once, and for no more than maxVerifyIDs. A refused request
// runs nothing.
func TestArchiveVerify414_IDs(t *testing.T) {
	srv, cat, _ := newArchiveServer(t)
	dir := t.TempDir()
	log := filepath.Join(dir, "ran")
	script := filepath.Join(dir, "archive.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho \"$*\" >> '"+log+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	be, err := archive.NewScriptBackend(archive.ScriptOptions{Path: script, WorkDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	srv.archiveBackend = be

	at := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	insert := func(id, state string) {
		t.Helper()
		if err := cat.InsertSegment(context.Background(), catalog.Segment{ID: id, State: state, TimeStart: at, TimeEnd: at.Add(time.Hour),
			RowCount: 1, SizeBytes: 1, CreatedAt: at, LocalPath: sql.NullString{String: filepath.Join(dir, "x"), Valid: true}}); err != nil {
			t.Fatal(err)
		}
	}
	states := []string{catalog.StateActive, catalog.StateSealed, catalog.StateArchived, catalog.StateRehydrated, catalog.StateLost}
	var all, runs []string
	for _, s := range states {
		insert("seg-"+s, s)
		all = append(all, "seg-"+s)
		runs = append(runs, "verify --segment-id seg-"+s)
	}
	// An id an older Logpond imported still verifies; one that holds a
	// path does not, though it is in the catalog.
	insert("my segment", catalog.StateArchived)
	insert("x/../../outside", catalog.StateRehydrated)
	full := make([]string, maxVerifyIDs)
	for i := range full {
		full[i] = "seg-sealed"
	}

	verify := func(ids []string) (int, string, []string) {
		t.Helper()
		_ = os.Remove(log)
		body, err := json.Marshal(map[string]any{"segment_ids": ids})
		if err != nil {
			t.Fatal(err)
		}
		rr := postJSON(t, srv, "/api/admin/archive/verify", string(body))
		b, _ := os.ReadFile(log)
		if len(b) == 0 {
			return rr.Code, rr.Body.String(), nil
		}
		return rr.Code, rr.Body.String(), strings.Split(strings.TrimSpace(string(b)), "\n")
	}
	for _, c := range []struct {
		name string
		ids  []string
		code int
		body string
		runs []string
	}{
		{"none", nil, 200, `"verified":1`, []string{"verify --all"}},
		{"empty list", []string{}, 200, `"verified":1`, []string{"verify --all"}},
		{"every state", all, 200, fmt.Sprintf(`"verified":%d`, len(states)), runs},
		{"an old import's id", []string{"my segment"}, 200, `"verified":1`, []string{"verify --segment-id my segment"}},
		{"at the limit, one id", full, 200, `"scanned":1`, []string{"verify --segment-id seg-sealed"}},
		{"over the limit", append(full, "seg-lost"), 400, `at most 200; leave it out`, nil},
		{"a path in the catalog", []string{"seg-sealed", "x/../../outside"}, 400, "cannot be used as a file name", nil},
		{"a path", []string{"../../etc/passwd"}, 400, "cannot be used as a file name", nil},
		{"empty id", []string{""}, 400, "cannot be used as a file name", nil},
		{"NUL", []string{"seg-sealed\x00"}, 400, "cannot be used as a file name", nil},
		{"unknown", []string{"seg-sealed", "seg-b", "--all", "seg-b", "SEG-SEALED"}, 404, `"segment_ids":["seg-b","--all","SEG-SEALED"]`, nil},
	} {
		code, body, ran := verify(c.ids)
		if code != c.code || !strings.Contains(body, c.body) || !reflect.DeepEqual(ran, c.runs) {
			t.Errorf("%s: %d %s, ran %q; want %d %s, %q", c.name, code, body, ran, c.code, c.body, c.runs)
		}
	}
}
