package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/dokku/logpond/internal/config"
)

// Keeping a checkpoint from merging the rows of very large events (#453).
//
// After a checkpoint DuckDB appends to a new row group, and the next
// checkpoint merges the part-filled ones at the end of the table into one.
// From mergeRows rows on it does so only once that doubles the first, but
// below that each time. A file can hold fewer events of 1MB than that, so
// every checkpoint read and rewrote all of them, and a merge keeps the
// rows it reads in memory together: it needed as much as the file's events
// take, until it ran out and invalidated the database. Without the merge a
// checkpoint needs what the rows new in its WAL take, however many came
// before them, and each WAL's rows keep a row group of their own.

// mergeRows is the rows of one DuckDB vector. A merge reads a vector at a
// time, and holds its strings meanwhile.
const mergeRows = 2048

// mergeTasks are DuckDB's own max_vacuum_tasks, and noMergeTasks turns
// the merges off.
const (
	mergeTasks   = 100
	noMergeTasks = 0
)

func setMergeTasks(n int) string { return fmt.Sprintf("SET GLOBAL max_vacuum_tasks=%d", n) }

// setMerges turns the merges of the checkpoint that conn runs next on or
// off: off when mergeRows events as large as the largest in one of files
// could take more than the memory limit in effect. DuckDB keeps that size
// in the file, so it is known after a restart as well, and ordinary events
// that follow large ones do not bring the merge back.
func (c *Connection) setMerges(ctx context.Context, conn *sql.Conn, files ...int) error {
	tasks := mergeTasks
	if limit, err := config.ParseDuckDBSize(c.set.Limit()); err == nil && limit > 0 {
		for _, f := range files {
			if n, ok := c.largestRow(ctx, conn, f); !ok || n > limit/mergeRows {
				tasks = noMergeTasks
			}
		}
	}
	if _, err := conn.ExecContext(ctx, setMergeTasks(tasks)); err != nil {
		return fmt.Errorf("setting the row group merges: %w", err)
	}
	return nil
}

// largestRow is the most bytes the strings of one row of file f can take:
// the longest value of each column together, from the table's statistics.
// The statement reads one row, whatever the file holds; rows are never
// deleted, so only an empty table lacks it. ok is false when the statement
// fails or a column lacks the figure.
func (c *Connection) largestRow(ctx context.Context, conn *sql.Conn, f int) (n int64, ok bool) {
	cols := []string{"service", "level", "message", "host", "source", "attributes", "rest"}
	if c.LegacyFiles()[f] {
		cols[len(cols)-1] = "raw"
	}
	for i, col := range cols {
		cols[i] = `CAST(regexp_extract(stats(` + col + `), '''max_string_length'': ([0-9]+)', 1) AS BIGINT)`
	}
	var sum sql.NullInt64
	err := conn.QueryRowContext(ctx, "SELECT "+strings.Join(cols, " + ")+" FROM "+quoteIdent(catalogs[f])+".main.events WHERE rowid = 0").Scan(&sum)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, true
	}
	return sum.Int64, err == nil && sum.Valid
}
