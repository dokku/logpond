// Package schema2test rewrites sealed Parquet files for tests (#143):
// as row schema version 2 with every row split or every row whole, or
// as version 1, the kind Logpond sealed before #394. It is how tests
// get a file of the version and row kind they want, whatever the
// build under test seals. It is not used outside tests.
package schema2test

import (
	"context"
	"database/sql/driver"
	"fmt"
	duckdbdriver "github.com/duckdb/duckdb-go/v2"
	"os"
	"strings"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// SchemaVersionKey is the Parquet key-value metadata key a version 2
// file carries its schema version under.
const SchemaVersionKey = "logpond.schema_version"

// Mode says how Rewrite stores each row's line.
type Mode int

const (
	// Split stores a row as message and rest when the line holds the
	// message's canonical encoding, and whole otherwise.
	Split Mode = iota
	// WholeLine stores every row's line whole in rest.
	WholeLine
)

// SplitLine cuts the first canonical encoding of message out of line.
// ok is false when the line does not hold it or the message is empty,
// and the row is then a whole-line row.
func SplitLine(line, message string) (rest string, at int, ok bool) {
	if message == "" {
		return line, -1, false
	}
	enc := string(ingest.AppendCanonicalString(nil, message))
	i := strings.Index(line, enc)
	if i < 0 {
		return line, -1, false
	}
	return line[:i] + line[i+len(enc):], i, true
}

// Rewrite rewrites the Parquet file at path, of either row schema
// version, as a version 2 file holding the same events in the same row
// order: the line is stored in rest, message_at and line_bytes as mode
// says, and the three body columns are NULL. Promoted columns, column
// types and the rows per row group are kept. It returns how many rows
// were stored split.
func Rewrite(ctx context.Context, path string, mode Mode) (split int, err error) {
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	db := conn.DB()
	src := strings.ReplaceAll(path, "'", "''")
	promoted, err := load(ctx, conn, src)
	if err != nil {
		return 0, err
	}
	stmts := []string{
		"ALTER TABLE t ADD COLUMN rest VARCHAR",
		"ALTER TABLE t ADD COLUMN message_at INTEGER",
		"ALTER TABLE t ADD COLUMN line_bytes INTEGER",
		"ALTER TABLE t ADD COLUMN body_offset BIGINT",
		"ALTER TABLE t ADD COLUMN body_length INTEGER",
		"ALTER TABLE t ADD COLUMN body_cuts VARCHAR[]",
		"UPDATE t SET rest = raw",
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			return 0, fmt.Errorf("%s: %w", s, err)
		}
	}
	if mode == Split {
		type row struct {
			n    int64
			rest string
			at   int
			size int
		}
		var todo []row
		rows, err := db.QueryContext(ctx, "SELECT lp_n, message, raw FROM t WHERE message IS NOT NULL AND raw IS NOT NULL")
		if err != nil {
			return 0, err
		}
		for rows.Next() {
			var n int64
			var message, raw string
			if err := rows.Scan(&n, &message, &raw); err != nil {
				rows.Close()
				return 0, err
			}
			if rest, at, ok := SplitLine(raw, message); ok {
				todo = append(todo, row{n, rest, at, len(raw)})
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return 0, err
		}
		// One joined update, fed in batches: a file may hold many rows.
		if _, err := db.ExecContext(ctx, "CREATE TABLE parts (n BIGINT, rest VARCHAR, off INTEGER, size INTEGER)"); err != nil {
			return 0, err
		}
		// Through an appender, which takes a rest that holds a NUL byte
		// whole as bytes (#406); a bound string ends at its first NUL.
		err = conn.Conn().Raw(func(dc any) error {
			a, err := duckdbdriver.NewAppenderFromConn(duckdb.DriverConn(dc), "", "parts")
			if err != nil {
				return err
			}
			for _, r := range todo {
				var rest driver.Value = r.rest
				if strings.IndexByte(r.rest, 0) >= 0 {
					rest = []byte(r.rest)
				}
				if err := a.AppendRow(r.n, rest, int32(r.at), int32(r.size)); err != nil {
					_ = a.Close()
					return err
				}
			}
			return a.Close()
		})
		if err != nil {
			return 0, err
		}
		if _, err := db.ExecContext(ctx, "UPDATE t SET rest = parts.rest, message_at = parts.off, line_bytes = parts.size FROM parts WHERE t.lp_n = parts.n"); err != nil {
			return 0, err
		}
		split = len(todo)
	}
	// Keep the file's rows per row group, so reads of the two versions
	// compare.
	var groupRows int64
	if err := db.QueryRowContext(ctx, "SELECT coalesce(max(row_group_num_rows), 0) FROM parquet_metadata('"+src+"')").Scan(&groupRows); err != nil {
		return 0, err
	}
	groupRows = max(groupRows, 1)
	tmp := path + ".v2"
	cols := coreColumns + `, rest, message_at, line_bytes, body_offset, body_length, body_cuts` + promoted
	copyStmt := fmt.Sprintf(`COPY (SELECT %s FROM t ORDER BY lp_n) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL %d, ROW_GROUP_SIZE %d, KV_METADATA {%s: '%d', '%s': '2'})`,
		cols, strings.ReplaceAll(tmp, "'", "''"), duckdb.SealZstdLevel, groupRows, duckdb.ZstdLevelKey, duckdb.SealZstdLevel, SchemaVersionKey)
	if _, err := db.ExecContext(ctx, copyStmt); err != nil {
		return 0, fmt.Errorf("writing version 2 file: %w", err)
	}
	return split, os.Rename(tmp, path)
}

// Version1 rewrites the Parquet file at path, of either row schema
// version, as a version 1 file, the kind Logpond sealed before #394:
// the same events in the same row order with each line whole in raw.
// Promoted columns, column types and the rows per row group are kept.
func Version1(ctx context.Context, path string) error {
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		return err
	}
	defer conn.Close()
	db := conn.DB()
	src := strings.ReplaceAll(path, "'", "''")
	promoted, err := load(ctx, conn, src)
	if err != nil {
		return err
	}
	var groupRows int64
	if err := db.QueryRowContext(ctx, "SELECT coalesce(max(row_group_num_rows), 0) FROM parquet_metadata('"+src+"')").Scan(&groupRows); err != nil {
		return err
	}
	tmp := path + ".v1"
	copyStmt := fmt.Sprintf(`COPY (SELECT %s, raw%s FROM t ORDER BY lp_n) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL %d, ROW_GROUP_SIZE %d, KV_METADATA {%s: '%d'})`,
		coreColumns, promoted, strings.ReplaceAll(tmp, "'", "''"), duckdb.SealZstdLevel, max(groupRows, 1), duckdb.ZstdLevelKey, duckdb.SealZstdLevel)
	if _, err := db.ExecContext(ctx, copyStmt); err != nil {
		return fmt.Errorf("writing version 1 file: %w", err)
	}
	return os.Rename(tmp, path)
}

// coreColumns are the columns both row schema versions have.
const coreColumns = `"timestamp", service, level, message, host, source, attributes`

// load reads the Parquet at src (quoted for SQL) into table t with its
// row number as lp_n and each row's whole line in raw, whichever
// version the file is, and returns its promoted columns as a select
// list that starts with a comma, or "".
func load(ctx context.Context, conn *duckdb.Connection, src string) (promoted string, err error) {
	db := conn.DB()
	if _, err := db.ExecContext(ctx, "CREATE TABLE t AS SELECT *, file_row_number AS lp_n FROM read_parquet('"+src+"', file_row_number=true)"); err != nil {
		return "", err
	}
	rows, err := db.QueryContext(ctx, "SELECT column_name FROM duckdb_columns() WHERE table_name = 't' ORDER BY column_index")
	if err != nil {
		return "", err
	}
	version2 := false
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return "", err
		}
		switch {
		case name == "rest":
			version2 = true
		case strings.HasPrefix(name, "attributes."):
			promoted += `, "` + strings.ReplaceAll(name, `"`, `""`) + `"`
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil || !version2 {
		return promoted, err
	}
	// A version 2 file: each line is rebuilt in Go, as a reader does.
	type line struct {
		n   int64
		raw string
	}
	var lines []line
	rows, err = db.QueryContext(ctx, "SELECT lp_n, coalesce(message, ''), rest, coalesce(message_at, -1) FROM t WHERE rest IS NOT NULL")
	if err != nil {
		return "", err
	}
	for rows.Next() {
		var n int64
		var message, rest string
		var at int
		if err := rows.Scan(&n, &message, &rest, &at); err != nil {
			rows.Close()
			return "", err
		}
		lines = append(lines, line{n, ingest.RebuildLine(message, rest, at)})
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", err
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE lines (n BIGINT, raw VARCHAR)"); err != nil {
		return "", err
	}
	err = conn.Conn().Raw(func(dc any) error {
		a, err := duckdbdriver.NewAppenderFromConn(duckdb.DriverConn(dc), "", "lines")
		if err != nil {
			return err
		}
		for _, l := range lines {
			var raw driver.Value = l.raw
			if strings.IndexByte(l.raw, 0) >= 0 {
				raw = []byte(l.raw)
			}
			if err := a.AppendRow(l.n, raw); err != nil {
				_ = a.Close()
				return err
			}
		}
		return a.Close()
	})
	if err != nil {
		return "", err
	}
	for _, s := range []string{
		"ALTER TABLE t ADD COLUMN raw VARCHAR",
		"UPDATE t SET raw = lines.raw FROM lines WHERE t.lp_n = lines.n",
		"ALTER TABLE t DROP COLUMN rest", "ALTER TABLE t DROP COLUMN message_at", "ALTER TABLE t DROP COLUMN line_bytes",
		"ALTER TABLE t DROP COLUMN body_offset", "ALTER TABLE t DROP COLUMN body_length", "ALTER TABLE t DROP COLUMN body_cuts",
		"DROP TABLE lines",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			return "", fmt.Errorf("%s: %w", s, err)
		}
	}
	return promoted, nil
}
