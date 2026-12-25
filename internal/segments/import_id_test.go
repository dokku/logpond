package segments

import (
	"bytes"
	"database/sql"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// Every id Logpond writes passes the import rule, for every window size
// and for late seals.
func TestCheckImportID_AcceptsWrittenIDs(t *testing.T) {
	at := time.Date(2026, 12, 25, 23, 47, 11, 0, time.UTC)
	for _, w := range []time.Duration{5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour, 2 * time.Hour, 3 * time.Hour, 4 * time.Hour, 6 * time.Hour, 8 * time.Hour, 12 * time.Hour, 24 * time.Hour} {
		id := SegmentID(at, w)
		for _, id := range []string{id, lateID(id, 1), lateID(id, 1<<31)} {
			if err := CheckImportID(id); err != nil {
				t.Errorf("%s: %v", id, err)
			}
			if err := CheckPathID(id); err != nil {
				t.Errorf("%s: %v", id, err)
			}
		}
	}
}

func TestCheckImportID_ErrorsAreSafeToShow(t *testing.T) {
	for _, id := range []string{"", "a\nb", "\x1b]0;x\a", "a\u202eb", "\xff\xfe", strings.Repeat("é", 4000), strings.Repeat("\x00", 4000)} {
		err := CheckImportID(id)
		if err == nil {
			t.Errorf("%q accepted", id)
			continue
		}
		if msg := err.Error(); len(msg) > 600 || strings.ContainsAny(msg, "\n\x00\x1b\a\u202e") {
			t.Errorf("%q: %q", id, msg)
		}
	}
}

// Whatever the id, the file names built from it stay in their folder,
// and two ids never share one.
func TestFilenames_StayInTheirFolder(t *testing.T) {
	seen := map[string]string{}
	for _, id := range []string{"202605121400", "odd id", "..", "", "../x", "x/../../y", "/etc/x", "a/b", "a\x00b"} {
		for _, name := range []string{ParquetFilename(id), ManifestFilename(id)} {
			p := filepath.Join("/data/rehydrated", name)
			if filepath.Dir(p) != "/data/rehydrated" || filepath.Base(p) != name || strings.Contains(name, "\x00") {
				t.Errorf("%q: %s", id, p)
			}
			if other, dup := seen[name]; dup {
				t.Errorf("%q and %q share %s", id, other, name)
			}
			seen[name] = id
		}
	}
	if got := ParquetFilename("odd id"); got != "segment-odd id.parquet" {
		t.Errorf("a harmless id's file moved to %s", got)
	}
}

func TestRemovableLocal(t *testing.T) {
	var log bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&log, nil))
	row := func(id string) catalog.Segment {
		return catalog.Segment{ID: id, LocalPath: sql.NullString{String: "/data/f.parquet", Valid: true}}
	}
	if got := RemovableLocal(row("odd id"), logger); !got.LocalPath.Valid || log.Len() != 0 {
		t.Errorf("%+v, log %s", got, &log)
	}
	if got := RemovableLocal(row("x/../y"), logger); got.LocalPath.Valid || got.LocalPath.String != "" ||
		!strings.Contains(log.String(), "/data/f.parquet") || !strings.Contains(log.String(), "x/../y") {
		t.Errorf("%+v, log %s", got, &log)
	}
}
