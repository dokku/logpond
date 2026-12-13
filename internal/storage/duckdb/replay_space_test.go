package duckdb

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/dokku/logpond/internal/diskspace"
)

// TestCheckReplaySpace pins checkReplaySpace's rules (#236): the need is
// the WALs' size plus a tenth plus the margin, and the check is skipped
// for WALs at most half the limit, no limit, or unreadable free space.
func TestCheckReplaySpace(t *testing.T) {
	const limit = "16MB" // 16,000,000 bytes
	const halfLimit = 8_000_000
	need := func(wal int64) int64 { return wal*10/9 + replaySpaceMargin }
	cases := []struct {
		name      string
		limit     string
		wal, bwal int64 // -1: no file
		free      int64
		freeErr   error
		full      bool
	}{
		{"just enough", limit, 30 << 20, -1, need(30 << 20), nil, false},
		{"one byte short", limit, 30 << 20, -1, need(30<<20) - 1, nil, true},
		{"both WALs count", limit, 20 << 20, 10 << 20, need(30<<20) - 1, nil, true},
		{"half the limit is skipped", limit, halfLimit, -1, 0, nil, false},
		{"just over half the limit is checked", limit, halfLimit + 1, -1, 0, nil, true},
		{"a limit that does not parse is checked", "80%", 1 << 20, -1, 0, nil, true},
		{"no limit is skipped", "", 30 << 20, -1, 0, nil, false},
		{"no WAL is skipped", limit, -1, -1, 0, nil, false},
		{"unreadable free space is skipped", limit, 30 << 20, -1, 0, diskspace.ErrUnsupported, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "seg.duckdb")
			for p, n := range map[string]int64{path + ".wal": tc.wal, path + ".b.wal": tc.bwal} {
				if n < 0 {
					continue
				}
				f, err := os.Create(p)
				if err != nil {
					t.Fatal(err)
				}
				if err := f.Truncate(n); err != nil {
					t.Fatal(err)
				}
				_ = f.Close()
			}
			old := freeSpace
			defer func() { freeSpace = old }()
			freeSpace = func(string) (diskspace.Usage, error) {
				return diskspace.Usage{Free: tc.free, Total: 1 << 40}, tc.freeErr
			}
			err := checkReplaySpace(path, tc.limit)
			if got := errors.Is(err, diskspace.ErrDiskFull); got != tc.full {
				t.Fatalf("refused %v (%v), want %v", got, err, tc.full)
			}
		})
	}
}
