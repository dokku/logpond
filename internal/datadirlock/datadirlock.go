// Package datadirlock keeps a second Logpond process off a data
// directory that another one is using (#234). Acquire takes an exclusive
// flock on <data_dir>/logpond.lock, waiting for as long as another
// process holds it; the kernel drops the lock when the holder exits, so
// a crash leaves nothing to clear. The file is never removed.
//
// It is a leaf package with no Logpond imports.
package datadirlock

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"time"
)

// FileName is the lock file's name inside the data directory.
const FileName = "logpond.lock"

// Options configures Acquire.
type Options struct {
	Logger *slog.Logger
	// Version is written to the lock file for a waiting process to log.
	Version string
	// Poll is how often a waiting process tries again (default 1s).
	Poll time.Duration
	// Repeat is how often a waiting process logs again (default 30s).
	Repeat time.Duration
}

func (o *Options) defaults() {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Poll <= 0 {
		o.Poll = time.Second
	}
	if o.Repeat <= 0 {
		o.Repeat = 30 * time.Second
	}
}

// holder is the line the lock's holder writes to the file. It is only
// logged by a waiting process, never trusted for the decision.
type holder struct {
	PID      int       `json:"pid"`
	Host     string    `json:"host"`
	LockedAt time.Time `json:"locked_at"`
	Version  string    `json:"version"`
}

// holderAttrs turns the file's contents into log attributes.
func holderAttrs(b []byte) []any {
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return []any{"holder", "unknown"}
	}
	var h holder
	if err := json.Unmarshal(b, &h); err != nil {
		if len(b) > 200 {
			b = b[:200]
		}
		return []any{"holder", strings.ToValidUTF8(string(b), "")}
	}
	return []any{"holder_pid", h.PID, "holder_host", h.Host, "holder_locked_at", h.LockedAt, "holder_version", h.Version}
}
