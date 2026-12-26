package segments

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/catalog"
)

// Checks on segment ids, which become file names, archive keys and
// folder names (#410). There are two, on purpose:
//
//   - CheckImportID is the rule for a new id, applied by every import
//     route through ReadImportManifest. It allows a short list of
//     characters.
//   - CheckPathID is the guard for an id already in the catalog, applied
//     wherever a local path is built or a local file removed. It refuses
//     only an id that would name another folder, so a row an older
//     Logpond imported under an odd but harmless name still archives,
//     rehydrates and evicts its own file.

// maxImportID is the longest id an import accepts. The longest name
// built from it, segment-<id>.manifest.json.tmp, stays well under the
// 255 bytes file systems allow.
const maxImportID = 128

// CheckImportID reports why an import may not use id, or nil. An id is 1
// to 128 letters, digits, dots, hyphens and underscores (ASCII), and
// starts with a letter or a digit. Every id Logpond writes fits: a
// window id (12 digits) and a late seal's (<window>-late-<n>). The error
// quotes the id, shortened, so it is safe to log and to show.
func CheckImportID(id string) error {
	if id == "" {
		return fmt.Errorf("manifest missing segment_id")
	}
	ok := len(id) <= maxImportID && isAlnum(id[0])
	for i := 0; ok && i < len(id); i++ {
		ok = isAlnum(id[i]) || id[i] == '-' || id[i] == '_' || id[i] == '.'
	}
	if ok {
		return nil
	}
	return fmt.Errorf("manifest segment_id %s is not allowed: use 1 to %d letters, digits, '-', '_' and '.', starting with a letter or a digit",
		quoteID(id), maxImportID)
}

func isAlnum(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// CheckPathID reports why id cannot name a file inside a segment
// folder, or nil: it is empty, or holds a path separator or a NUL.
func CheckPathID(id string) error {
	if id != "" && !strings.ContainsAny(id, "/\x00"+string(filepath.Separator)) {
		return nil
	}
	return fmt.Errorf("segment id %s cannot be used as a file name", quoteID(id))
}

// quoteID quotes id for a message: control and other unprintable
// characters are escaped, and a long id is cut.
func quoteID(id string) string {
	const limit = 64
	if len(id) <= limit {
		return fmt.Sprintf("%q", id)
	}
	cut := limit
	for cut > limit-utf8.UTFMax && !utf8.RuneStart(id[cut]) {
		cut--
	}
	return fmt.Sprintf("%q... (%d bytes)", id[:cut], len(id))
}

// fileStem is the name of segment id's files without their suffix,
// segment-<id>. Whatever the id, it is one path element: an id that
// CheckPathID refuses gets a name no segment has, so a caller that
// missed the check finds no file rather than another folder's.
func fileStem(id string) string {
	if CheckPathID(id) == nil {
		return "segment-" + id
	}
	sum := sha256.Sum256([]byte(id))
	return "segment-invalid-id-" + hex.EncodeToString(sum[:8])
}

// ReadImportManifest is ReadManifestFile for a manifest being imported:
// its segment id must also pass CheckImportID, and its counts must not
// be negative (not in Validate, so an archived segment whose manifest
// repeats an older import's counts can still be rehydrated). Its window
// must not end in the future (checkImportWindow), and its times must be
// ones the catalog can hold (checkImportTimes); segmentWindow is
// segment_window, for a manifest that gives none. Every import route
// reads its manifest with it, before it writes outside its staging
// folder.
func ReadImportManifest(path string, segmentWindow time.Duration) (Manifest, error) {
	m, err := ReadManifestFile(path)
	if err != nil {
		return Manifest{}, err
	}
	if err := CheckImportID(m.SegmentID); err != nil {
		return Manifest{}, err
	}
	if m.RowCount < 0 || m.SizeBytes < 0 || m.SizeCompressed < 0 {
		return Manifest{}, fmt.Errorf("manifest row_count, size_bytes and size_compressed must not be negative")
	}
	if err := checkImportTimes(m); err != nil {
		return Manifest{}, err
	}
	if err := checkImportWindow(m, segmentWindow, importClock()); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// checkImportTimes refuses a time the catalog cannot read back (#417). A
// time with an offset can pass the years JSON takes once it is in UTC.
// Early years are fine: a segment Logpond sealed can hold an event dated
// in them.
func checkImportTimes(m Manifest) error {
	for _, f := range []struct {
		name string
		t    time.Time
	}{
		{"time_start", m.TimeStart}, {"time_end", m.TimeEnd},
		{"window_start", m.WindowStart}, {"window_end", m.WindowEnd},
	} {
		if t := f.t.UTC(); t.Before(catalog.MinSegmentTime) || t.After(catalog.MaxSegmentTime) {
			return fmt.Errorf("manifest %s %s is, in UTC, %s, outside the years 0 to 9999", f.name, f.t.Format(time.RFC3339), t.Format(time.RFC3339))
		}
	}
	return nil
}

// importAhead is how far ahead of this server's clock an import's window
// may end: a day, for clocks that are off. The longest segment_window is
// a day too, so a window that was sealed by hand right after it opened
// passes.
const importAhead = 24 * time.Hour

// importClock is the clock every import route checks windows against.
var importClock = time.Now

// checkImportWindow refuses an import whose window, the one its row
// would get, ends more than importAhead after now (#417). Only the
// window counts: a segment with one event dated far ahead is one Logpond
// can have written itself (#231).
func checkImportWindow(m Manifest, segmentWindow time.Duration, now time.Time) error {
	start, end := ImportWindow(m, segmentWindow)
	if !end.After(now.Add(importAhead)) {
		return nil
	}
	date := func(t time.Time) string { return t.UTC().Format(time.RFC3339) }
	return fmt.Errorf("the segment's window, %s to %s, ends in the future: this server's clock says %s, and an import's window may end at most %d hours after that; correct window_start and window_end in the manifest, or the clock that is wrong",
		date(start), date(end), date(now), int(importAhead/time.Hour))
}

// RemovableLocal returns seg as a removal of its local files may use it.
// A row imported before #410 can have an id that names another folder;
// its local_path is then not known to be the segment's own file, so the
// path is dropped and logged, and the caller goes on to update the row
// without deleting anything. Any other row is returned as it is.
func RemovableLocal(seg catalog.Segment, logger *slog.Logger) catalog.Segment {
	if !seg.LocalPath.Valid || seg.LocalPath.String == "" {
		return seg
	}
	err := CheckPathID(seg.ID)
	if err == nil {
		return seg
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn("not deleting a segment's local file: its id names a path, so the file may not be the segment's; check it and remove it by hand",
		"segment_id", seg.ID, "path", seg.LocalPath.String, "err", err)
	seg.LocalPath.String, seg.LocalPath.Valid = "", false
	return seg
}
