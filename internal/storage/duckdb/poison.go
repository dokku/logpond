package duckdb

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"syscall"

	duckdbdriver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/ingest"
)

// Classifying an error from appending rows or flushing the appender
// (#326). Through the appender's C API DuckDB returns its raw message:
// the "<Type> Error:" prefix duckdb-go maps error types from is gone,
// so a refused row (invalid UTF-8) and an out-of-memory both arrive as
// ErrorTypeInvalid. AppendRow wraps its cause, but the driver's own
// checks have no type. The message and the stage are what there is.
//
// An error is transient unless it is recognised: the flusher holds and
// retries a transient error as before, so a misclassification never
// sets aside a row that would have stored.

// transientMarkers are texts of errors that pass with time: a full or
// failing disk, an interrupted or conflicting statement, a fatal error.
// DuckDB's IO errors raised in C carry no errno, so the errno texts are
// matched as well as errors.Is.
var transientMarkers = []string{
	"IO Error",
	"No space left",
	"File too large",
	"Input/output error",
	"Disk quota exceeded",
	"Read-only file system",
	"Could not write file",
	"Could not read from file",
	"Interrupt",
	"INTERRUPT",
	"FATAL",
	"TransactionContext",
	"context canceled",
	"deadline exceeded",
}

// retainedMarkers are texts of errors that may depend on the store's
// state rather than the row: a row failing with one may be retried
// alone but is never set aside.
var retainedMarkers = []struct{ text, reason string }{
	{"Out of Memory", "memory"},
	{"out of memory", "memory"},
	{"failed to pin", "memory"},
	{"could not allocate", "memory"},
	{"failed to allocate", "memory"},
	{"memory_limit", "memory"},
	{"INTERNAL", "internal"},
	{"Internal Error", "internal"},
	{"assertion failure", "internal"},
	{"internal_errors", "internal"},
	// duckdb-go's own: "internal error: please file a bug report".
	{"internal error", "internal"},
}

// refusalMarkers are texts of errors caused by a row's values. The
// lower-case ones are duckdb-go's own checks before a value reaches
// DuckDB (a timestamp past year 294246 is "conversion error").
var refusalMarkers = []struct{ text, reason string }{
	{"could not append row: conversion error", "conversion"},
	{"could not append row: cast error", "conversion"},
	{"could not append row: invalid input", "invalid_input"},
	{"Invalid unicode", "invalid_utf8"},
	{"Conversion Error:", "conversion"},
	{"Out of Range Error:", "out_of_range"},
	{"Invalid Input Error:", "invalid_input"},
	{"Mismatch Type Error:", "type_mismatch"},
	{"Invalid type Error:", "type_mismatch"},
	{"Constraint Error:", "constraint"},
}

// setValuePlace is what the driver puts between "could not append row"
// and its reason: the place in the chunk of the value it refused.
var setValuePlace = regexp.MustCompile(`could not append row: failed to set value: at row \d+, col \d+: `)

var refusalTypes = map[duckdbdriver.ErrorType]string{
	duckdbdriver.ErrorTypeConversion:   "conversion",
	duckdbdriver.ErrorTypeOutOfRange:   "out_of_range",
	duckdbdriver.ErrorTypeInvalidInput: "invalid_input",
	duckdbdriver.ErrorTypeMismatchType: "type_mismatch",
	duckdbdriver.ErrorTypeInvalidType:  "type_mismatch",
	duckdbdriver.ErrorTypeConstraint:   "constraint",
}

// classifyAppendError wraps err, raised while appending rows or
// flushing the appender, in an *ingest.PoisonError unless it is
// transient, which it returns as it is.
func classifyAppendError(err error) error {
	if err == nil || IsInvalidated(err) {
		return err
	}
	for _, target := range []error{context.Canceled, context.DeadlineExceeded,
		syscall.ENOSPC, syscall.EFBIG, syscall.EIO, syscall.EDQUOT, syscall.EROFS} {
		if errors.Is(err, target) {
			return err
		}
	}
	full := setValuePlace.ReplaceAllString(err.Error(), "could not append row: ")
	// A value quoted in a message cannot supply a refusal marker, nor
	// make a known refusal look transient or retained. With unbalanced
	// quotes the refusal markers are looked for only before the first
	// quote, and the others in the whole message, so a stray apostrophe
	// neither fakes a reason nor hides a full disk.
	known, reason := "", ""
	for _, m := range refusalMarkers {
		if strings.Contains(stripQuoted(full, true), m.text) {
			known, reason = m.text, m.reason
			break
		}
	}
	if known == "" {
		var de *duckdbdriver.Error
		if errors.As(err, &de) {
			if r, ok := refusalTypes[de.Type]; ok {
				known, reason = "type", r
			}
		}
	}
	text := full
	if known != "" {
		text = stripQuoted(full, false)
	}
	for _, m := range transientMarkers {
		if strings.Contains(text, m) {
			return err
		}
	}
	for _, m := range retainedMarkers {
		if strings.Contains(text, m.text) {
			return &ingest.PoisonError{Reason: m.reason, Retain: true, Err: err}
		}
	}
	if known != "" {
		return &ingest.PoisonError{Reason: reason, Known: true, Err: err}
	}
	return &ingest.PoisonError{Err: err}
}

// stripQuoted removes balanced '...' and "..." spans from s. When the
// quotes do not pair up (a quoted value holding a stray apostrophe), it
// returns s as it is, or, with strict, only the text before the first
// quote, so no part of a value is left to match a refusal marker.
func stripQuoted(s string, strict bool) string {
	var b strings.Builder
	var open byte
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case open == 0 && (c == '\'' || c == '"'):
			b.WriteString(s[start:i])
			open, start = c, i
		case open != 0 && c == open:
			open, start = 0, i+1
		}
	}
	if open != 0 {
		if strict {
			return s[:strings.IndexAny(s, `'"`)]
		}
		return s
	}
	b.WriteString(s[start:])
	return b.String()
}
