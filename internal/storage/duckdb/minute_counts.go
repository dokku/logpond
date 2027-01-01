package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// EpochMsSQL is a row's time in whole epoch milliseconds, the rest cut
// off toward zero: before 1970 that is a millisecond later than Go's
// UnixMilli, so Go compares with EpochMs. Not epoch_ms: since DuckDB 2.0
// that rounds, which puts an event of the last half millisecond of a
// minute in the next one, and it fails on a TIMESTAMP_MS or TIMESTAMP_NS
// column (duckdb/duckdb#29262, #453).
const EpochMsSQL = `(epoch_us("timestamp") // 1000)`

// EpochMs is t as EpochMsSQL gives a row of that time.
func EpochMs(t time.Time) int64 { return t.UnixMicro() / 1000 }

// FloorNanosSQL is a "timestamp" column in nanoseconds floored to the
// microsecond, as a TIMESTAMPTZ. That is what a cast of the text of the
// file's statistics gives, and Go's UnixMicro, before 1970 too, where
// DuckDB's division alone goes toward zero.
const FloorNanosSQL = `make_timestamptz(epoch_ns("timestamp") // 1000 - (epoch_ns("timestamp") % 1000 < 0)::BIGINT)`

// MicrosAnyTypeSQL is the "timestamp" column as a TIMESTAMPTZ, for a
// statement that does not know the column's type. DuckDB settles the CASE
// before it reads a row.
const MicrosAnyTypeSQL = `CASE WHEN typeof("timestamp") IN ('TIMESTAMP_NS', 'TIMESTAMPTZ_NS') THEN ` + FloorNanosSQL + ` ELSE "timestamp"::TIMESTAMPTZ END`

// MinuteCountsSQL groups a table's events by minute and level, the
// minute as epoch milliseconds divided by 60,000 the way the histogram
// buckets them (#130). src is the table or table function to read.
func MinuteCountsSQL(src string) string {
	return `SELECT ` + EpochMsSQL + ` // 60000 AS m, level, count(*) FROM ` + src + ` GROUP BY ALL`
}

// MinuteCounts returns the segment's events per minute and level, from
// the same events table its row count and export read, for the counts a
// seal stores (#130).
func (c *Connection) MinuteCounts(ctx context.Context) (catalog.SegmentCounts, error) {
	rows, err := c.Conn().QueryContext(ctx, MinuteCountsSQL("events"))
	if err != nil {
		return catalog.SegmentCounts{}, fmt.Errorf("counting events per minute: %w", err)
	}
	defer rows.Close()
	return ScanMinuteCounts(rows)
}

// ScanMinuteCounts reads MinuteCountsSQL's rows into counts, keeping
// per-minute totals only once there are more than
// catalog.MaxCountLevels levels.
func ScanMinuteCounts(rows *sql.Rows) (catalog.SegmentCounts, error) {
	var b catalog.CountsBuilder
	for rows.Next() {
		var g catalog.MinuteCount
		if err := rows.Scan(&g.Minute, &g.Level, &g.Count); err != nil {
			return catalog.SegmentCounts{}, fmt.Errorf("scanning minute counts: %w", err)
		}
		b.Add(g)
	}
	if err := rows.Err(); err != nil {
		return catalog.SegmentCounts{}, err
	}
	return b.Counts(), nil
}
