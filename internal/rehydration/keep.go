// Package rehydration holds the rules for a rehydrated segment's time
// limit (#156) that the JSON API and the web UI share: parsing and
// validating a chosen limit, the dialog's presets, extending, pinning
// and setting a limit, the lengthen-only bump, the per-segment rehydrate
// flow both rehydrate jobs run, and eviction.
//
// internal/ui must not import internal/api, so this package is where
// the two meet.
package rehydration

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/config"
)

// MaxTTLDays is the longest limit a rehydrated segment can have, and the
// furthest away an extended limit can end.
const MaxTTLDays = config.MaxRehydrationTTLDays

// fallbackDays is the default when rehydration.ttl_days is 0 or below.
const fallbackDays = 7

// Day is one day of a time limit.
const Day = 24 * time.Hour

// Stable error codes.
const (
	CodeBadRequest        = "bad_request"
	CodeInvalidTTLDays    = "invalid_ttl_days"
	CodeNotFound          = "not_found"
	CodeNotRehydrated     = "not_rehydrated"
	CodeSegmentPersistent = "segment_persistent"
	CodeConcurrentUpdate  = "concurrent_update"
)

// Error is a validation or state error with a stable code. Callers map
// codes to their own statuses: the API answers not_rehydrated as
// 404 not_found, the UI routes as 409.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return e.Message }

func errf(code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// DefaultDays normalises rehydration.ttl_days: 0 or below means 7. Used
// at startup and on every reload.
func DefaultDays(cfg int) int {
	if cfg <= 0 {
		return fallbackDays
	}
	return cfg
}

// Keep is a chosen limit for a rehydrate: a number of days from now, or
// persistent (kept until removed).
type Keep struct {
	Days       int
	Persistent bool
}

// EvictAt is the evict_after the choice gives when applied at now; nil
// for persistent.
func (k Keep) EvictAt(now time.Time) *time.Time {
	if k.Persistent {
		return nil
	}
	t := now.UTC().Add(time.Duration(k.Days) * Day)
	return &t
}

// Details is the choice in the shape the audit log records.
func (k Keep) Details() map[string]any {
	if k.Persistent {
		return map[string]any{"persistent": true}
	}
	return map[string]any{"ttl_days": k.Days}
}

func checkDays(field string, days int) error {
	if days < 1 || days > MaxTTLDays {
		return errf(CodeInvalidTTLDays, "%s must be between 1 and %d", field, MaxTTLDays)
	}
	return nil
}

// ParseKeep validates POST /api/rehydrate's ttl_days and persistent. A
// ttl_days of 0 (or omitted) means defaultDays.
func ParseKeep(ttlDays int, persistent bool, defaultDays int) (Keep, error) {
	if persistent {
		if ttlDays != 0 {
			return Keep{}, errf(CodeBadRequest, "ttl_days and persistent: true can't both be set")
		}
		return Keep{Persistent: true}, nil
	}
	if ttlDays == 0 {
		return Keep{Days: DefaultDays(defaultDays)}, nil
	}
	if err := checkDays("ttl_days", ttlDays); err != nil {
		return Keep{}, err
	}
	return Keep{Days: ttlDays}, nil
}

// ParseKeepForm validates the UI's keep form field: a number of days,
// "persistent", or empty for defaultDays (so a page rendered before this
// field existed still works).
func ParseKeepForm(v string, defaultDays int) (Keep, error) {
	v = strings.TrimSpace(v)
	switch v {
	case "":
		return Keep{Days: DefaultDays(defaultDays)}, nil
	case "persistent":
		return Keep{Persistent: true}, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return Keep{}, errf(CodeBadRequest, "keep must be a number of days or persistent")
	}
	if err := checkDays("keep", n); err != nil {
		return Keep{}, err
	}
	return Keep{Days: n}, nil
}

// Preset is one choice in the rehydrate dialog.
type Preset struct {
	// Value is the keep form value: "1", "7", "30" or "persistent".
	Value      string
	Days       int
	Persistent bool
	Default    bool
}

// Presets are the dialog's choices: 1, 7 and 30 days and until removed,
// with the configured default marked. A default that isn't 1, 7 or 30
// is added as its own choice, in day order.
func Presets(defaultDays int) []Preset {
	def := DefaultDays(defaultDays)
	days := []int{1, 7, 30}
	found := false
	for _, d := range days {
		if d == def {
			found = true
		}
	}
	if !found {
		out := make([]int, 0, 4)
		added := false
		for _, d := range days {
			if !added && def < d {
				out = append(out, def)
				added = true
			}
			out = append(out, d)
		}
		if !added {
			out = append(out, def)
		}
		days = out
	}
	ps := make([]Preset, 0, len(days)+1)
	for _, d := range days {
		ps = append(ps, Preset{Value: strconv.Itoa(d), Days: d, Default: d == def})
	}
	return append(ps, Preset{Value: "persistent", Persistent: true})
}

// ExtendBase is what an extension adds to: the later of the current
// limit and now, so a limit that has passed (before the evictor swept)
// extends from now.
func ExtendBase(current time.Time, now time.Time) time.Time {
	if current.After(now) {
		return current.UTC()
	}
	return now.UTC()
}

// ExtendedLimit adds days to the current limit (or to now, when it has
// passed). The result can't be more than MaxTTLDays from now.
func ExtendedLimit(current time.Time, now time.Time, days int) (time.Time, error) {
	if err := checkDays("extend_days", days); err != nil {
		return time.Time{}, err
	}
	t := ExtendBase(current, now).Add(time.Duration(days) * Day)
	if t.After(now.UTC().Add(MaxTTLDays * Day)) {
		return time.Time{}, errf(CodeInvalidTTLDays, "the new limit would be more than %d days away", MaxTTLDays)
	}
	return t, nil
}
