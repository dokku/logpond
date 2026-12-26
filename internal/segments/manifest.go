package segments

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// ManifestVersion is the manifest version of a segment whose Parquet
// has row schema version 1 (PRD §10.3).
const ManifestVersion = 1

// ManifestVersion2 is the manifest version of a segment whose Parquet
// has row schema version 2 (#143). An older Logpond refuses it, which
// is what keeps it from importing or rehydrating a file it cannot read.
const ManifestVersion2 = 2

// Row schema versions (PRD §7.2). Version 1 stores the line in raw;
// version 2 stores it as message and rest.
const (
	SchemaVersion1 = 1
	SchemaVersion2 = 2
)

// ManifestVersionFor is the manifest version written for a segment of
// the given row schema version.
func ManifestVersionFor(schema int) int {
	if schema >= SchemaVersion2 {
		return ManifestVersion2
	}
	return ManifestVersion
}

// Manifest mirrors the JSON document described in PRD §10.3. It is
// produced at archive time when no manifest exists yet alongside a
// sealed Parquet, and is the commit marker for the S3 backend.
type Manifest struct {
	ManifestVersion  int       `json:"manifest_version"`
	SchemaVersion    int       `json:"schema_version"`
	SegmentID        string    `json:"segment_id"`
	TimeStart        time.Time `json:"time_start"`
	TimeEnd          time.Time `json:"time_end"`
	RowCount         int64     `json:"row_count"`
	SizeBytes        int64     `json:"size_bytes"`
	SizeCompressed   int64     `json:"size_compressed"`
	Compression      string    `json:"compression"`
	CompressionLevel int       `json:"compression_level"`
	SourceNames      []string  `json:"source_names"`
	ParquetFilename  string    `json:"parquet_filename"`
	ParquetSHA256    string    `json:"parquet_sha256"`
	Persistent       bool      `json:"persistent"`
	// WindowStart and WindowEnd are the segment's window (#231).
	// TimeStart and TimeEnd are its events' earliest and latest times,
	// which `logpond read` and import use to find events. The window is
	// optional: a manifest written before #231 has none, and a zero
	// value is left out when encoding and means absent.
	WindowStart time.Time `json:"window_start,omitzero"`
	WindowEnd   time.Time `json:"window_end,omitzero"`
	// The bodies file of a version 2 segment (#143): its name beside
	// the Parquet, its checksum and size, and the largest window of
	// bodies one statement reads. All four are absent for a segment
	// without a bodies file.
	BodiesFilename    string `json:"bodies_filename,omitempty"`
	BodiesSHA256      string `json:"bodies_sha256,omitempty"`
	BodiesSize        int64  `json:"bodies_size,omitempty"`
	BodiesWindowBytes int64  `json:"bodies_window_bytes,omitempty"`
}

// Schema is the row schema version the manifest names: schema_version,
// or 1 for a manifest that has none.
func (m Manifest) Schema() int {
	if m.SchemaVersion == 0 {
		return SchemaVersion1
	}
	return m.SchemaVersion
}

// HasBodies reports whether the manifest names a bodies file.
func (m Manifest) HasBodies() bool {
	return m.BodiesFilename != "" || m.BodiesSHA256 != "" || m.BodiesSize != 0 || m.BodiesWindowBytes != 0
}

// Encode renders the manifest as canonical pretty JSON. The same bytes
// are written to disk and uploaded to S3, so callers that need a SHA-256
// of the manifest can hash whatever Encode returns.
func (m Manifest) Encode() ([]byte, error) {
	return json.MarshalIndent(m, "", "  ")
}

// Validate enforces the invariants the rest of the codebase relies on
// when reading a manifest from disk or S3. ReadManifestFile checks that
// the time bounds are there: the zero time.Time is also an event's date.
func (m Manifest) Validate() error {
	if m.ManifestVersion != ManifestVersion && m.ManifestVersion != ManifestVersion2 {
		return fmt.Errorf("unsupported manifest_version %d", m.ManifestVersion)
	}
	// A manifest with no schema_version is version 1; the field was
	// not checked before #143.
	switch m.Schema() {
	case SchemaVersion1:
	case SchemaVersion2:
		if m.ManifestVersion != ManifestVersion2 {
			return fmt.Errorf("manifest_version %d cannot carry schema_version %d", m.ManifestVersion, m.SchemaVersion)
		}
	default:
		return fmt.Errorf("unsupported schema_version %d", m.SchemaVersion)
	}
	if m.HasBodies() {
		// Reading a bodies file arrives with the code that writes one.
		return fmt.Errorf("manifest names a bodies file, which this version of Logpond cannot read")
	}
	if m.SegmentID == "" {
		return fmt.Errorf("manifest missing segment_id")
	}
	if m.ParquetSHA256 == "" {
		return fmt.Errorf("manifest missing parquet_sha256")
	}
	if m.ParquetFilename == "" {
		return fmt.Errorf("manifest missing parquet_filename")
	}
	if !m.WindowStart.IsZero() && !m.WindowEnd.IsZero() && m.WindowEnd.Before(m.WindowStart) {
		return fmt.Errorf("manifest window_end %s is before window_start %s", m.WindowEnd, m.WindowStart)
	}
	return nil
}

// ManifestFilename returns the canonical manifest filename for a given
// segment id: segment-{id}.manifest.json.
func ManifestFilename(segmentID string) string {
	return fileStem(segmentID) + ".manifest.json"
}

// ParquetFilename returns the canonical parquet filename for a given
// segment id: segment-{id}.parquet.
func ParquetFilename(segmentID string) string {
	return fileStem(segmentID) + ".parquet"
}

// WriteManifestFile writes m to path atomically (tmp + rename + fsync).
// The directory is fsync'd too so the manifest is durable.
func WriteManifestFile(m Manifest, path string) error {
	buf, err := m.Encode()
	if err != nil {
		return fmt.Errorf("encoding manifest: %w", err)
	}
	dir := filepath.Dir(path)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf, 0o644); err != nil {
		return fmt.Errorf("writing %s: %w", tmp, err)
	}
	if err := fsyncFile(tmp); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("fsync %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("renaming %s -> %s: %w", tmp, path, err)
	}
	if err := fsyncDir(dir); err != nil {
		return fmt.Errorf("fsync dir %s: %w", dir, err)
	}
	return nil
}

// MaxManifestBytes is the largest manifest Logpond reads (#410). One it
// writes takes about 700 bytes plus, for each source in the segment, the
// name (at most 64 characters) and 8 bytes: 1 MiB holds over 14,000
// sources in one segment.
const MaxManifestBytes = 1 << 20

// ErrManifestTooLarge is a manifest over MaxManifestBytes.
var ErrManifestTooLarge = fmt.Errorf("the manifest is larger than %d bytes", MaxManifestBytes)

// ReadManifestFile parses the manifest at path, returning the decoded
// struct plus a validation error if the document is missing required
// fields. It reads at most MaxManifestBytes.
func ReadManifestFile(path string) (Manifest, error) {
	f, err := os.Open(path)
	if err != nil {
		return Manifest{}, fmt.Errorf("reading %s: %w", path, err)
	}
	defer f.Close()
	buf, err := io.ReadAll(io.LimitReader(f, MaxManifestBytes+1))
	if err != nil {
		return Manifest{}, fmt.Errorf("reading %s: %w", path, err)
	}
	if len(buf) > MaxManifestBytes {
		return Manifest{}, fmt.Errorf("%s: %w", path, ErrManifestTooLarge)
	}
	var m Manifest
	if err := json.Unmarshal(buf, &m); err != nil {
		return Manifest{}, fmt.Errorf("parsing %s: %w", path, err)
	}
	if err := m.Validate(); err != nil {
		return Manifest{}, fmt.Errorf("%s: %w", path, err)
	}
	// 0001-01-01T00:00:00Z, which some programs send for an unset time, is
	// Go's zero time, so the fields say whether a bound is missing (#435).
	var bounds struct {
		TimeStart *time.Time `json:"time_start"`
		TimeEnd   *time.Time `json:"time_end"`
	}
	if err := json.Unmarshal(buf, &bounds); err != nil {
		return Manifest{}, fmt.Errorf("parsing %s: %w", path, err)
	}
	if bounds.TimeStart == nil || bounds.TimeEnd == nil {
		return Manifest{}, fmt.Errorf("%s: manifest missing time bounds", path)
	}
	return m, nil
}

// BuildManifest assembles a Manifest from the segment row plus the local
// parquet path. parquetSHA, when empty, is recomputed from the file.
// level is the zstd level the file was written at, which the archive
// reads from the file with ParquetZstdLevel (#162).
func BuildManifest(segmentID string, timeStart, timeEnd time.Time, rowCount, sizeBytes, sizeCompressed int64,
	sourceNames []string, parquetPath, parquetSHA string, persistent bool, level int) (Manifest, error) {

	if parquetSHA == "" {
		sum, sz, err := hashAndSize(parquetPath)
		if err != nil {
			return Manifest{}, err
		}
		parquetSHA = sum
		if sizeCompressed == 0 {
			sizeCompressed = sz
		}
	}
	if sizeBytes == 0 {
		sizeBytes = sizeCompressed
	}
	m := Manifest{
		ManifestVersion:  ManifestVersion,
		SchemaVersion:    1,
		SegmentID:        segmentID,
		TimeStart:        timeStart.UTC(),
		TimeEnd:          timeEnd.UTC(),
		RowCount:         rowCount,
		SizeBytes:        sizeBytes,
		SizeCompressed:   sizeCompressed,
		Compression:      "zstd",
		CompressionLevel: level,
		SourceNames:      append([]string{}, sourceNames...),
		ParquetFilename:  filepath.Base(parquetPath),
		ParquetSHA256:    parquetSHA,
		Persistent:       persistent,
	}
	if !strings.HasSuffix(m.ParquetFilename, ".parquet") {
		m.ParquetFilename = ParquetFilename(segmentID)
	}
	return m, nil
}

// ParquetSHA256 is a thin wrapper over hashAndSize exported for callers
// outside the segments package (archive backends). Returns the hex
// digest and the file size in bytes.
func ParquetSHA256(path string) (string, int64, error) {
	return hashAndSize(path)
}

// legacyZstdLevel is the level files sealed before #162 were written at;
// they carry no duckdb.ZstdLevelKey.
const legacyZstdLevel = 3

// ParquetZstdLevel reads the zstd level the Parquet file at path was
// sealed at from its key-value metadata (duckdb.ZstdLevelKey), or
// returns 3 for a file without the key, sealed before #162. It reads
// only the footer, on one thread under the inspect reader's floor. A
// file that cannot be read is an error.
func ParquetZstdLevel(ctx context.Context, path string) (int, error) {
	c, err := openInspectConn(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = c.Close() }()
	conn := c.Conn()
	if err := inspectSettings(ctx, conn, inspectFloor, 1); err != nil {
		return 0, err
	}
	var v string
	q := fmt.Sprintf("SELECT decode(value) FROM parquet_kv_metadata('%s') WHERE decode(key) = ?", escapeSingleQuotes(path))
	switch err := conn.QueryRowContext(ctx, q, duckdb.ZstdLevelKey).Scan(&v); {
	case errors.Is(err, sql.ErrNoRows):
		return legacyZstdLevel, nil
	case err != nil:
		return 0, fmt.Errorf("reading the zstd level of %s: %w", path, err)
	}
	level, err := strconv.Atoi(v)
	if err != nil || level < 1 || level > 22 {
		return 0, fmt.Errorf("parquet %s records zstd level %q", path, v)
	}
	return level, nil
}
