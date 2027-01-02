package duckdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/dokku/logpond/internal/promote"
)

// FoldWAL attaches the database file at path alone in a private
// instance, which replays its WAL, checkpoints it and detaches it, so
// the file holds every committed row and no WAL is left next to it
// (#204). Recovery folds a leftover second file before renaming it, so
// a rename never separates a file from its WAL.
func FoldWAL(ctx context.Context, path string) error {
	return FoldWALWith(ctx, path, PrivateOptions{})
}

// FoldWALWith is FoldWAL in a private instance set up by o (#144). A
// fold does not stop when ctx is cancelled: DuckDB replays and
// checkpoints to the end and then reports "Interrupted". A fold that
// reports an error once ctx is done, with no WAL left next to the file,
// finished and returns nil.
func FoldWALWith(ctx context.Context, path string, o PrivateOptions) error {
	err := foldWAL(ctx, path, o)
	if err != nil && ctx.Err() != nil {
		if _, serr := os.Stat(path + ".wal"); errors.Is(serr, os.ErrNotExist) {
			return nil
		}
	}
	return err
}

func foldWAL(ctx context.Context, path string, o PrivateOptions) error {
	c, err := openPrivate(ctx, o)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	conn := c.Conn()
	for _, stmt := range []string{
		// A checkpoint on several threads that runs out of memory can
		// crash the process: duckdb/duckdb#28847 (#449).
		"SET threads=1",
		setMergeTasks(noMergeTasks),
		"ATTACH " + quoteString(path) + " AS fold",
		"CHECKPOINT fold",
		"DETACH fold",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("folding the WAL of %s: %w", path, err)
		}
	}
	return nil
}

// LateExport describes the Parquet file ExportLateParquet wrote.
type LateExport struct {
	Rows      int64
	TimeStart time.Time
	TimeEnd   time.Time
	Sources   []string
	// Copy is how the export's final copy ran (#141).
	Copy SealExportResult
}

// LateAttributesSQL is the attributes column of a row sealed late for
// window intended: logpond_late is always set, and
// logpond_intended_segment is added only when the event has none, so an
// event that was already late keeps the window it belongs to (#204).
// NULL becomes an object holding the two marks.
func LateAttributesSQL(intended string) string {
	idJSON, _ := json.Marshal(map[string]string{"logpond_intended_segment": intended})
	return fmt.Sprintf(`CAST(json_merge_patch(json_merge_patch(%s, coalesce(attributes, '{}')), '{"logpond_late":true}') AS VARCHAR)`,
		quoteString(string(idJSON)))
}

// ExportLateParquet seals the database file at path, a second file an
// older Logpond left behind after sealing its window, into the Parquet
// file outPath, with every row marked late for window intended
// (LateAttributesSQL). The file is attached read-only, so it must hold
// no WAL (FoldWAL). The rows are copied into a private in-memory
// database set up by o (its spill folder, a cap on it, and its memory
// limit; #144), then exported like a seal (ExportParquetWith, with so).
// A file with
// no rows writes nothing and reports zero rows. Cancelling ctx stops
// the copy and the export within milliseconds.
func ExportLateParquet(ctx context.Context, path, outPath, intended string, o PrivateOptions, so SealExportOptions, promoted ...promote.Field) (LateExport, error) {
	var out LateExport
	c, err := openPrivate(ctx, o)
	if err != nil {
		return out, err
	}
	defer func() { _ = c.Close() }()
	conn := c.Conn()
	fail := func(err error) (LateExport, error) {
		return LateExport{}, fmt.Errorf("sealing %s late: %w", path, err)
	}
	if _, err := conn.ExecContext(ctx, "ATTACH "+quoteString(path)+" AS late (READ_ONLY)"); err != nil {
		return fail(err)
	}
	// A file from before #143 holds whole lines in raw (#143).
	var raw int
	if err := conn.QueryRowContext(ctx, legacyTableSQL("late")).Scan(&raw); err != nil {
		return fail(err)
	}
	line := "rest, message_at, line_bytes, body_offset, body_length, body_cuts"
	if raw > 0 {
		line = "raw, NULL, NULL, NULL, NULL, NULL"
	}
	for _, stmt := range []string{
		`INSERT INTO events SELECT "timestamp", service, level, message, host, source, ` + LateAttributesSQL(intended) + `, ` + line + ` FROM late.main.events`,
		"DETACH late",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fail(err)
		}
	}
	if out.Rows, err = c.RowCount(ctx); err != nil {
		return fail(err)
	}
	if out.Rows == 0 {
		return out, nil
	}
	if out.TimeStart, out.TimeEnd, _, err = c.TimeRange(ctx); err != nil {
		return fail(err)
	}
	if out.Sources, err = c.SourceNames(ctx); err != nil {
		return fail(err)
	}
	if out.Copy, err = c.ExportParquetWith(ctx, outPath, so, promoted...); err != nil {
		return fail(err)
	}
	return out, nil
}
