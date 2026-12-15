package duckdb

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/dokku/logpond/internal/catalog"
)

// MinuteCountsSQL groups a table's events by minute and level, the
// minute as epoch milliseconds divided by 60,000 the way the histogram
// buckets them (#130). src is the table or table function to read.
func MinuteCountsSQL(src string) string {
	return `SELECT epoch_ms("timestamp") // 60000 AS m, level, count(*) FROM ` + src + ` GROUP BY ALL`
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
