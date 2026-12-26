package catalog

import (
	"context"
	"fmt"
	"time"
)

// archivedOnlyInRangeQuery takes (to, from, state). Its test checks the
// plan seeks idx_segments_state_time_end.
const archivedOnlyInRangeQuery = `
        SELECT ` + segmentColumns + ` FROM segments
        WHERE time_start <= ?
          AND time_end   >= ?
          AND state = ?
          AND (local_path IS NULL OR local_path = '')
        ORDER BY time_start ASC`

// ArchivedOnlyInRange returns the archived segments with no local file
// whose [time_start, time_end] overlaps [from, to], oldest first, with
// the same inclusive bounds as SegmentsInRange. These are the parts of a
// search range that only a rehydrate can bring back (#39). It reads
// catalog metadata only, seeking idx_segments_state_time_end on
// (state, time_end) so a range with nothing archived costs an empty
// index seek (#81).
func (c *Catalog) ArchivedOnlyInRange(ctx context.Context, from, to time.Time) ([]Segment, error) {
	rows, err := c.db.QueryContext(ctx, archivedOnlyInRangeQuery, catalogTime(to), catalogTime(from), StateArchived)
	if err != nil {
		return nil, fmt.Errorf("listing archived-only segments in range: %w", err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ListUnfinishedJobs returns the pending and running jobs of jobType,
// newest first by started_at.
func (c *Catalog) ListUnfinishedJobs(ctx context.Context, jobType string) ([]Job, error) {
	rows, err := c.db.QueryContext(ctx, `
        SELECT `+jobColumns+` FROM jobs
        WHERE state IN (?, ?) AND type = ?
        ORDER BY started_at DESC`,
		JobStatePending, JobStateRunning, jobType,
	)
	if err != nil {
		return nil, fmt.Errorf("listing unfinished %s jobs: %w", jobType, err)
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}
