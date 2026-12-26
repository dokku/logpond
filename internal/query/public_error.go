package query

import (
	"context"
	"errors"
	"time"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// failedMessage is what a caller is told of an error with no message of
// its own (#416).
const failedMessage = "the query failed; the server log has the details"

// namedErrors are the errors whose text is written for the caller.
var namedErrors = []error{
	ErrInvalidTimeRange, ErrTimeRangeTooLarge, ErrCursorInvalidated, ErrInvalidFilter, ErrInvalidSort,
	ErrInvalidSearch, ErrFilterTooDeep, ErrFilterTooLarge, ErrTimestampCheck,
	ErrSealedReadsBusy, ErrSealedReadOutOfMemory, ErrSegmentTooLarge, ErrSegmentSealing,
	duckdb.ErrReopening, diskspace.ErrSegmentUnavailable,
}

// Expected reports whether err is one of the executor's named errors, a
// cancellation or a deadline, rather than a failure for the log.
func Expected(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	for _, named := range namedErrors {
		if errors.Is(err, named) {
			return true
		}
	}
	// A segment that cannot be searched says why itself (#425).
	return errors.As(err, new(*WrongColumnsError))
}

// PublicMessage is the text of an executor error for its caller: a named
// error's own, and a general one for any other, whose text can hold SQL,
// segment ids and file paths (#416). The caller logs err itself.
func PublicMessage(err error) string {
	switch {
	case !Expected(err):
		return failedMessage
	case errors.Is(err, context.Canceled):
		return "the query was cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "the query ran out of time"
	}
	var wc *WrongColumnsError
	if errors.As(err, &wc) {
		return wc.Error()
	}
	// One that needs more memory to open is not the disk's fault, and says
	// what to do (#443).
	var nm diskspace.NeedsMemoryError
	if errors.As(err, &nm) {
		return nm.Error()
	}
	if errors.Is(err, diskspace.ErrNeedsMemory) {
		return diskspace.ErrNeedsMemory.Error()
	}
	// These two are wrapped with the segment, and with why it can't be
	// opened.
	for _, named := range []error{duckdb.ErrReopening, diskspace.ErrSegmentUnavailable} {
		if errors.Is(err, named) {
			return named.Error()
		}
	}
	return err.Error()
}

// JSONTime is t in UTC, unless that leaves the years 0 to 9999, which RFC
// 3339 and encoding/json hold: a time sent with an offset can. Then it is
// the same instant with an offset that brings it back (#416).
func JSONTime(t time.Time) time.Time {
	const far = 23*3600 + 59*60
	switch t = t.UTC(); {
	case t.Year() > 9999:
		return t.In(time.FixedZone("", -far))
	case t.Year() < 0:
		return t.In(time.FixedZone("", far))
	}
	return t
}
