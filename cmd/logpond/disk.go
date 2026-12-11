package main

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
)

// buildDiskMonitor builds the free-space monitor (#144) over the data
// directory, the segment directories and the folder uploads are
// buffered in. It returns nil when free space cannot be measured here.
func buildDiskMonitor(cfg *config.Config, lim limits.Result, window time.Duration, m *metrics.Metrics, logger *slog.Logger) (*diskspace.Monitor, error) {
	var explicit int64
	if cfg.Storage.DiskReserve != "" {
		n, err := config.ParseSize(cfg.Storage.DiskReserve)
		if err != nil {
			return nil, fmt.Errorf("parsing storage.disk_reserve: %w", err)
		}
		explicit = n
	}
	seg := filepath.Join(cfg.DataDir, "segments")
	dirs := []diskspace.Dir{
		{Name: "data", Path: cfg.DataDir},
		{Name: "active", Path: filepath.Join(seg, "active")},
		{Name: "tmp", Path: filepath.Join(seg, "tmp")},
		{Name: "sealed", Path: filepath.Join(seg, "sealed")},
	}
	// The segment manager makes these too; the monitor needs them now.
	for _, d := range dirs {
		if err := os.MkdirAll(d.Path, 0o755); err != nil {
			return nil, err
		}
	}
	dirs = append(dirs, diskspace.Dir{Name: "upload_tmp", Path: os.TempDir()})
	if msg := explicitReserveWarning(explicit, lim.RingBuffer.Bytes); msg != "" {
		logger.Warn(msg, "disk_reserve_bytes", explicit, "ring_buffer_bytes", lim.RingBuffer.Bytes)
	}
	terms := diskspace.TermsFrom(lim, window, explicit)
	mon, err := diskspace.New(diskspace.Options{Dirs: dirs, Terms: terms, Logger: logger, Observer: m})
	if err != nil || mon == nil {
		return nil, err
	}
	s := mon.Last()
	logger.Info("disk reserve", "reserve_bytes", s.Reserve, "source", s.ReserveSource,
		"free_bytes", s.Free, "total_bytes", s.Total, "level", s.Level.String())
	return mon, nil
}

// explicitReserveWarning is the warning for a storage.disk_reserve below
// twice the ring buffer, the most the ingest journal writes at a stop
// (#166); "" when there is nothing to warn about. The derived reserve
// always holds it.
func explicitReserveWarning(explicit, ringBuffer int64) string {
	if explicit <= 0 || explicit >= 2*ringBuffer {
		return ""
	}
	return "storage.disk_reserve is below twice memory_limits.ring_buffer; a stop on a full disk may not have room to journal the events it could not store"
}
