// Package archive holds the off-local-disk persistence layer for
// sealed segments. It exposes a Backend interface and ships concrete
// implementations (S3 today; script in Phase 9). Retention and the
// /api/archive handler dispatch through this package.
package archive

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
)

// SegmentRef carries the catalog metadata an archive backend needs to
// describe and locate a sealed segment. TimeStart and TimeEnd are its
// events' earliest and latest times; WindowStart and WindowEnd its
// window, which places it in the archive (#231). Build one from a
// catalog row with RefFromSegment.
type SegmentRef struct {
	ID            string
	TimeStart     time.Time
	TimeEnd       time.Time
	WindowStart   time.Time
	WindowEnd     time.Time
	S3URL         string // the catalog's s3_url: where the S3 backend put it
	RowCount      int64
	SizeBytes     int64
	ParquetPath   string
	ManifestPath  string // empty if the manifest hasn't been generated yet
	ParquetSHA256 string // empty if the seal pass didn't record one
	SourceNames   []string
	Persistent    bool
	// SchemaVersion is the row schema of the Parquet (#143); 0 is 1.
	SchemaVersion int
}

// RefFromSegment builds the SegmentRef of a catalog row. source_names
// is decoded only when it is a JSON array; any other value is logged
// and taken as no sources. A row without a stored window (the startup
// backfill skipped it on a full disk) gets no window, so its manifest
// carries none and its key comes from its id. logger may be nil.
func RefFromSegment(seg catalog.Segment, logger *slog.Logger) SegmentRef {
	ref := SegmentRef{
		ID:          seg.ID,
		TimeStart:   seg.TimeStart,
		TimeEnd:     seg.TimeEnd,
		RowCount:    seg.RowCount,
		SizeBytes:   seg.SizeBytes,
		SourceNames: []string{},

		SchemaVersion: seg.Schema(),
	}
	if seg.WindowStored() {
		ref.WindowStart, ref.WindowEnd = seg.WindowStart, seg.WindowEnd
	}
	if seg.LocalPath.Valid {
		ref.ParquetPath = seg.LocalPath.String
	}
	if seg.ParquetSHA256.Valid {
		ref.ParquetSHA256 = seg.ParquetSHA256.String
	}
	if seg.S3URL.Valid {
		ref.S3URL = seg.S3URL.String
	}
	if seg.SourceNames.Valid && strings.HasPrefix(strings.TrimSpace(seg.SourceNames.String), "[") {
		if err := json.Unmarshal([]byte(seg.SourceNames.String), &ref.SourceNames); err != nil {
			if logger == nil {
				logger = slog.Default()
			}
			logger.Warn("archive: bad source_names", "segment_id", seg.ID, "err", err)
			ref.SourceNames = []string{}
		}
	}
	return ref
}

// windowStart is where the segment goes in the archive: its window's
// start, else the window its id names, else its earliest event (an
// imported segment whose id names no window).
func (r SegmentRef) windowStart() time.Time {
	if !r.WindowStart.IsZero() {
		return r.WindowStart
	}
	if t, err := segments.ParseSealedID(r.ID); err == nil {
		return t
	}
	return r.TimeStart
}

// zstdLevelOf reads the zstd level a Parquet was sealed at; tests whose
// fixtures are not Parquet swap it.
var zstdLevelOf = segments.ParquetZstdLevel

// parquetSchemaOf reads a Parquet's row schema version from its
// columns.
var parquetSchemaOf = segments.ParquetSchemaVersion

// manifestFor builds the manifest of ref's Parquet with its window. The
// compression level comes from the file (#162); a file whose footer
// cannot be read fails the archive.
func manifestFor(ctx context.Context, ref SegmentRef, compressed int64, sha string) (segments.Manifest, error) {
	level, err := zstdLevelOf(ctx, ref.ParquetPath)
	if err != nil {
		return segments.Manifest{}, err
	}
	m, err := segments.BuildManifest(
		ref.ID, ref.TimeStart, ref.TimeEnd,
		ref.RowCount, ref.SizeBytes, compressed,
		ref.SourceNames, ref.ParquetPath, sha, ref.Persistent, level,
	)
	if err != nil {
		return segments.Manifest{}, err
	}
	// The schema version is the one the Parquet's columns tell (#143),
	// whatever its catalog row says: a row can predate the column or
	// have been registered without it. A footer whose schema cannot be
	// read falls back to the row's.
	schema, err := parquetSchemaOf(ref.ParquetPath)
	if err != nil {
		slog.Default().Warn("archive: reading the parquet's schema version failed; the manifest takes the catalog's",
			"segment_id", ref.ID, "schema_version", max(ref.SchemaVersion, segments.SchemaVersion1), "err", err)
		schema = ref.SchemaVersion
	}
	if schema > segments.SchemaVersion1 {
		m.SchemaVersion = schema
		m.ManifestVersion = segments.ManifestVersionFor(schema)
	}
	m.WindowStart, m.WindowEnd = ref.WindowStart.UTC(), ref.WindowEnd.UTC()
	if ref.WindowStart.IsZero() || ref.WindowEnd.IsZero() {
		m.WindowStart, m.WindowEnd = time.Time{}, time.Time{}
	}
	return m, nil
}

// ArchiveResult records what the backend stored. Catalog fields are
// populated from these values via Catalog.MarkSegmentArchived. Stdout
// and Stderr are populated by the script backend; the S3 backend leaves
// them empty.
type ArchiveResult struct {
	S3URL          string // populated by the S3 backend
	ArchiveRef     string // populated by the script backend
	ManifestSHA256 string // optional - SHA of the manifest contents
	ParquetSHA256  string // mirrored from the segment ref or recomputed
	AlreadyPresent bool   // true when the backend short-circuited an existing copy
	Manifest       segments.Manifest
	Stdout         string
	Stderr         string
}

// VerifyResult is the union type returned by Verify across backends.
// Either ScanS3 or ScanScript will be populated depending on which
// backend produced the result.
type VerifyResult struct {
	Backend  string         `json:"backend"`
	Scanned  int            `json:"scanned"`
	Verified int            `json:"verified,omitempty"`
	Failed   []VerifyFailed `json:"failed,omitempty"`

	OrphanedParquets   []string `json:"orphaned_parquets,omitempty"`
	DanglingManifests  []string `json:"dangling_manifests,omitempty"`
	MissingParquets    []string `json:"missing_parquets,omitempty"`
	MismatchedChecksum []string `json:"mismatched_checksum,omitempty"`

	// Stdout/Stderr aggregate the script backend's captured output for
	// the admin UI / jobs row. Empty for the S3 backend.
	Stdout string `json:"-"`
	Stderr string `json:"-"`
}

// VerifyFailed is the per-segment failure shape for the script backend.
type VerifyFailed struct {
	SegmentID string `json:"segment_id"`
	ExitCode  int    `json:"exit_code,omitempty"`
	Note      string `json:"note,omitempty"`
}

// Capabilities reports which Backend methods are usable. The script
// backend may discover modes lazily at runtime; the S3 backend supports
// all three.
type Capabilities struct {
	Archive  bool
	Retrieve bool
	Verify   bool
	Name     string // "s3", "script", or "none"
}

// CapabilityDetail is the admin-facing per-mode probe state. Values are
// "yes" / "no" / "unknown" (script backend only emits "unknown" when
// probe couldn't determine availability up front).
type CapabilityDetail struct {
	Backend  string `json:"backend"`
	Archive  string `json:"archive"`
	Retrieve string `json:"retrieve"`
	Verify   string `json:"verify"`
}

// Backend is the off-disk archive contract. Implementations must be
// safe for concurrent calls; serialization (one invocation at a time)
// is the caller's responsibility when required.
type Backend interface {
	Capabilities() Capabilities
	CapabilityDetail() CapabilityDetail
	Archive(ctx context.Context, ref SegmentRef) (ArchiveResult, error)
	Retrieve(ctx context.Context, ref SegmentRef, outDir string) (RetrieveResult, error)
	Verify(ctx context.Context, segIDs []string) (VerifyResult, error)
}

// RetrieveResult is the local-side outcome of a Retrieve call.
type RetrieveResult struct {
	ParquetPath  string
	ManifestPath string
	Manifest     segments.Manifest
	Stdout       string
	Stderr       string
}

// ErrUnsupported is returned by backends for modes they don't implement
// (PRD §7.9.3 exit-code 64 maps here; S3 never returns it).
var ErrUnsupported = errors.New("archive: operation not supported by backend")

// ErrAlreadyPresent indicates the backend short-circuited a duplicate
// upload because the destination already held a copy with the expected
// SHA-256.
var ErrAlreadyPresent = errors.New("archive: already present")

// NoneBackend is the default backend when archive.backend=none. It
// reports zero capabilities and returns ErrUnsupported for every call,
// which keeps the rest of the system uniform.
type NoneBackend struct{}

// Capabilities implements Backend.
func (NoneBackend) Capabilities() Capabilities {
	return Capabilities{Name: "none"}
}

// CapabilityDetail implements Backend.
func (NoneBackend) CapabilityDetail() CapabilityDetail {
	return CapabilityDetail{Backend: "none", Archive: "no", Retrieve: "no", Verify: "no"}
}

// Archive implements Backend.
func (NoneBackend) Archive(context.Context, SegmentRef) (ArchiveResult, error) {
	return ArchiveResult{}, ErrUnsupported
}

// Retrieve implements Backend.
func (NoneBackend) Retrieve(context.Context, SegmentRef, string) (RetrieveResult, error) {
	return RetrieveResult{}, ErrUnsupported
}

// Verify implements Backend.
func (NoneBackend) Verify(context.Context, []string) (VerifyResult, error) {
	return VerifyResult{Backend: "none"}, ErrUnsupported
}
