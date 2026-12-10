package duckdb

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dokku/logpond/internal/promote"
)

// FoldWAL attaches the database file at path alone in a private
// instance, which replays its WAL, checkpoints it and detaches it, so
// the file holds every committed row and no WAL is left next to it
// (#204). Recovery folds a leftover second file before renaming it, so
// a rename never separates a file from its WAL.
func FoldWAL(ctx context.Context, path string) error {
	c, err := Open(ctx, "", "")
	if err != nil {
		return fmt.Errorf("opening in-memory duckdb: %w", err)
	}
	defer func() { _ = c.Close() }()
	conn := c.Conn()
	for _, stmt := range []string{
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
// database that spills to tempDir and runs under memoryLimit ("" for
// DuckDB's default), then exported like a seal (ExportParquet). A file
// with no rows writes nothing and reports zero rows.
func ExportLateParquet(ctx context.Context, path, outPath, intended, tempDir, memoryLimit string, promoted ...promote.Field) (LateExport, error) {
	var out LateExport
	c, err := Open(ctx, "", memoryLimit)
	if err != nil {
		return out, fmt.Errorf("opening in-memory duckdb: %w", err)
	}
	defer func() { _ = c.Close() }()
	conn := c.Conn()
	fail := func(err error) (LateExport, error) {
		return LateExport{}, fmt.Errorf("sealing %s late: %w", path, err)
	}
	for _, stmt := range []string{
		"SET temp_directory=" + quoteString(tempDir),
		"ATTACH " + quoteString(path) + " AS late (READ_ONLY)",
		`INSERT INTO events SELECT "timestamp", service, level, message, host, source, ` + LateAttributesSQL(intended) + `, raw FROM late.main.events`,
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
	if err := c.ExportParquet(ctx, outPath, promoted...); err != nil {
		return fail(err)
	}
	return out, nil
}
