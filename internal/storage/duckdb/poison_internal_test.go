package duckdb

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"

	duckdbdriver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/ingest"
)

// #326: classifyAppendError on the real messages the probe saw and on
// one of each marker, so a driver wording change fails here.
func TestClassifyAppendError(t *testing.T) {
	const (
		transient = "transient"
		known     = "known"
		retained  = "retained"
		unknown   = "unknown"
	)
	duck := func(typ duckdbdriver.ErrorType, msg string) error {
		return fmt.Errorf("flushing appender: database/sql/driver: %w", &duckdbdriver.Error{Type: typ, Msg: msg})
	}
	cases := []struct {
		name   string
		err    error
		class  string
		reason string
	}{
		{"year past 294246 (real)", errors.New("appending row 3000: database/sql/driver: could not append row: conversion error: cannot convert 300000, minimum: -290307, maximum: 294246"), known, "conversion"},
		{"year past 294246 (real, duckdb-go)", errors.New("appending row 2500: database/sql/driver: could not append row: failed to set value: at row 452, col 0: conversion error: cannot convert 300000, minimum: -290307, maximum: 294246"), known, "conversion"},
		{"cast error (duckdb-go)", errors.New("appending row 1: database/sql/driver: could not append row: failed to set value: at row 1, col 0: cast error: cannot cast int to TIMESTAMP"), known, "conversion"},
		{"go invalid input (duckdb-go)", errors.New("appending row 1: database/sql/driver: could not append row: failed to set value: at row 1, col 0: invalid input: expected x, got y"), known, "invalid_input"},
		{"invalid UTF-8 (real)", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Invalid unicode (byte sequence mismatch) detected in segment statistics update\ncould not close appender: appended and not yet flushed data has been invalidated due to error"), known, "invalid_utf8"},
		{"300MiB row out of memory (real)", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: could not allocate block of size 300.0 MiB (496.0 KiB/61.0 MiB used)\n\nPossible solutions:\n* Reducing the number of threads (SET threads=X)\n* Disabling insertion-order preservation (SET preserve_insertion_order=false)\n* Increasing the memory limit (SET memory_limit='4GB')\ncould not close appender: appended and not yet flushed data has been invalidated due to error"), retained, "memory"},
		{"cast error", errors.New("appending row 1: database/sql/driver: could not append row: cast error: cannot cast int to TIMESTAMP"), known, "conversion"},
		{"go invalid input", errors.New("appending row 1: database/sql/driver: could not append row: invalid input: expected x, got y"), known, "invalid_input"},
		{"conversion prefix", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Conversion Error: Could not convert string 'abc' to INT32"), known, "conversion"},
		{"out of range prefix", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Out of Range Error: value out of range"), known, "out_of_range"},
		{"invalid input prefix", duck(duckdbdriver.ErrorTypeInvalid, "Invalid Input Error: bad"), known, "invalid_input"},
		{"mismatch prefix", duck(duckdbdriver.ErrorTypeInvalid, "Mismatch Type Error: bad"), known, "type_mismatch"},
		{"constraint prefix", duck(duckdbdriver.ErrorTypeInvalid, "Constraint Error: NOT NULL constraint failed"), known, "constraint"},
		{"typed conversion", duck(duckdbdriver.ErrorTypeConversion, "something"), known, "conversion"},
		{"typed invalid type", duck(duckdbdriver.ErrorTypeInvalidType, "something"), known, "type_mismatch"},
		{"a value quoting IO Error stays known", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Conversion Error: Could not convert string 'IO Error' to INT32"), known, "conversion"},
		{"a value quoting memory_limit stays known", duck(duckdbdriver.ErrorTypeInvalid, "Conversion Error: Could not convert string \"memory_limit INTERNAL\" to DATE"), known, "conversion"},

		{"out of memory prefix", duck(duckdbdriver.ErrorTypeOutOfMemory, "Out of Memory Error: failed to pin block"), retained, "memory"},
		{"failed to allocate", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: failed to allocate data of size 1GB"), retained, "memory"},
		{"internal", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: INTERNAL Error: Attempted to access index 3 within vector of size 3"), retained, "internal"},
		{"internal docs link", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: something broke. See https://duckdb.org/docs/stable/dev/internal_errors"), retained, "internal"},
		{"assertion failure", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: assertion failure in segment"), retained, "internal"},

		{"invalidated", duck(duckdbdriver.ErrorTypeFatal, "FATAL Error: Failed: database has been invalidated"), transient, ""},
		{"IO error prefix", duck(duckdbdriver.ErrorTypeIO, "IO Error: Could not write file \"/data/seg.duckdb\": No space left on device"), transient, ""},
		{"no space, prefix stripped", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Could not write file \"/data/seg.duckdb\": No space left on device"), transient, ""},
		{"an apostrophe in the data dir does not hide no space", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Conversion Error: could not write to /data/o'brien/seg.duckdb: No space left on device"), transient, ""},
		{"input/output error from Close", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Input/output error"), transient, ""},
		{"file too large", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: File too large"), transient, ""},
		{"disk quota", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Disk quota exceeded"), transient, ""},
		{"read-only fs", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Read-only file system"), transient, ""},
		{"could not read from file", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Could not read from file \"x\""), transient, ""},
		{"interrupted", duck(duckdbdriver.ErrorTypeInterrupt, "INTERRUPT Error: Interrupted!"), transient, ""},
		{"transaction conflict", duck(duckdbdriver.ErrorTypeTransaction, "TransactionContext Error: conflict"), transient, ""},
		{"errno", fmt.Errorf("flushing appender: %w", syscall.ENOSPC), transient, ""},
		{"cancelled", fmt.Errorf("appending row 1: %w", context.Canceled), transient, ""},

		{"duckdb-go internal error", errors.New("appending row 1: internal error: please file a bug report at duckdb-go"), retained, "internal"},
		{"a real refusal quoting an apostrophe stays known", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: Conversion Error: Could not convert string 'it's' to INT32"), known, "conversion"},
		{"a value with a stray apostrophe cannot supply a marker", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: could not store 'it's Conversion Error: x' here"), unknown, ""},
		{"unrecognised", duck(duckdbdriver.ErrorTypeInvalid, "Failed to append: something new"), unknown, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyAppendError(tc.err)
			pe, ok := ingest.AsPoison(got)
			class := transient
			if ok {
				switch {
				case pe.Known:
					class = known
				case pe.Retain:
					class = retained
				default:
					class = unknown
				}
			}
			if class != tc.class {
				t.Fatalf("class %s, want %s (err %v)", class, tc.class, got)
			}
			if ok && pe.Reason != tc.reason {
				t.Fatalf("reason %q, want %q", pe.Reason, tc.reason)
			}
			if !errors.Is(got, tc.err) && got != tc.err {
				t.Fatal("the original error is not in the chain")
			}
		})
	}
}

func TestStripQuoted(t *testing.T) {
	for in, want := range map[string][2]string{
		`a 'b' c "d" e`:        {`a  c  e`, `a  c  e`},
		`unbalanced 'quote`:    {`unbalanced 'quote`, `unbalanced `},
		`"/data/o'brien": x`:   {`: x`, `: x`},
		`it's "a" path`:        {`it's "a" path`, `it`},
		`no quotes`:            {`no quotes`, `no quotes`},
		`'IO Error' to INT32`:  {` to INT32`, ` to INT32`},
		`"x" and 'y' and "z"`:  {` and  and `, ` and  and `},
		`"open " 'and' "close`: {`"open " 'and' "close`, ``},
		`a 'it's' b`:           {`a 'it's' b`, `a `},
	} {
		if got := stripQuoted(in, false); got != want[0] {
			t.Errorf("stripQuoted(%q, false) = %q, want %q", in, got, want[0])
		}
		if got := stripQuoted(in, true); got != want[1] {
			t.Errorf("stripQuoted(%q, true) = %q, want %q", in, got, want[1])
		}
	}
}
