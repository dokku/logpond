package duckdb

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
)

// freeSpace measures the filesystem holding a path; tests replace it.
var freeSpace = diskspace.Measure

// replaySpaceMargin is free space a WAL replay needs beyond its spill.
const replaySpaceMargin = 256 << 20

// checkReplaySpace refuses to open a segment's files when replaying
// their WALs might not fit in the free space (#236). The replay runs
// under limit and spills what does not fit to path + ".tmp", next to
// the files. DuckDB 1.4.1 sometimes aborts the whole process when that
// spill runs out of room, instead of failing the ATTACH, so the open is
// refused before any instance exists. The error wraps
// diskspace.ErrDiskFull: the caller defers the open as on a full disk.
//
// The spill is taken as the WALs' whole size, plus a tenth for DuckDB's
// cap on it (90% of the free space) and a margin. Replays measured
// spilled about half their WAL, but replayed rows can take more memory
// than their WAL. The check is skipped when the WALs are at most half
// the limit, when there is no limit, and where free space cannot be
// read.
func checkReplaySpace(path, limit string) error {
	if limit == "" {
		return nil
	}
	var wal int64
	for _, p := range []string{path + ".wal", path + ".b.wal"} {
		if st, err := os.Stat(p); err == nil {
			wal += st.Size()
		}
	}
	if wal == 0 {
		return nil
	}
	if n, err := config.ParseDuckDBSize(limit); err == nil && wal <= n/2 {
		return nil
	}
	u, err := freeSpace(filepath.Dir(path))
	if err != nil {
		return nil
	}
	need := wal*10/9 + replaySpaceMargin
	if u.Free >= need {
		return nil
	}
	return fmt.Errorf("replaying the WALs of %s needs %s free for its spill (the WALs' %s, plus a tenth and %s), and %s is free: %w",
		path, diskspace.FormatBytes(need), diskspace.FormatBytes(wal), diskspace.FormatBytes(replaySpaceMargin),
		diskspace.FormatBytes(u.Free), diskspace.ErrDiskFull)
}
