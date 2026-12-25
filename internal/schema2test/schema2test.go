// Package schema2test writes row schema version 2 Parquet files for
// tests (#143). Logpond itself does not write version 2 yet: the code
// that reads it lands first, and this package is how its tests get
// files to read. It is not used outside tests.
package schema2test

import (
	"context"
	"fmt"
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

// Rewrite rewrites the version 1 Parquet file at path as a version 2
// file holding the same events in the same row order: raw is replaced
// by rest, message_at and line_bytes, and the three body columns are
// added as NULLs. Promoted columns, column types and the rows per row
// group are kept. It
// returns how many rows were stored split.
func Rewrite(ctx context.Context, path string, mode Mode) (split int, err error) {
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	db := conn.DB()
	src := strings.ReplaceAll(path, "'", "''")
	stmts := []string{
		"CREATE TABLE t AS SELECT *, file_row_number AS lp_n FROM read_parquet('" + src + "', file_row_number=true)",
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
		rows.Close()
		if err := rows.Err(); err != nil {
			return 0, err
		}
		// One joined update, fed in batches: a file may hold many rows.
		if _, err := db.ExecContext(ctx, "CREATE TABLE parts (n BIGINT, rest VARCHAR, off INTEGER, size INTEGER)"); err != nil {
			return 0, err
		}
		const batch = 500
		for start := 0; start < len(todo); start += batch {
			part := todo[start:min(start+batch, len(todo))]
			args := make([]any, 0, 4*len(part))
			for _, r := range part {
				args = append(args, r.n, r.rest, r.at, r.size)
			}
			q := "INSERT INTO parts VALUES " + strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?), ", len(part)), ", ")
			if _, err := db.ExecContext(ctx, q, args...); err != nil {
				return 0, err
			}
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
	copyStmt := fmt.Sprintf(`COPY (SELECT * EXCLUDE (raw, lp_n, file_row_number) FROM t ORDER BY lp_n) TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL %d, ROW_GROUP_SIZE %d, KV_METADATA {%s: '%d', '%s': '2'})`,
		strings.ReplaceAll(tmp, "'", "''"), duckdb.SealZstdLevel, groupRows, duckdb.ZstdLevelKey, duckdb.SealZstdLevel, SchemaVersionKey)
	if _, err := db.ExecContext(ctx, copyStmt); err != nil {
		return 0, fmt.Errorf("writing version 2 file: %w", err)
	}
	return split, os.Rename(tmp, path)
}
