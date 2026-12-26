package catalog

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// MinSegmentTime and MaxSegmentTime bound the times a segment row can
// hold (#417). The catalog stores a time as text, and the driver reads
// back only years 0 to 9999, which are also the ones JSON takes.
var (
	MinSegmentTime = time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
	MaxSegmentTime = time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
)

// segmentTime scans a segment's time bounds and window. A time past the
// years the driver reads comes as its text, and is taken as the nearest
// time it does read. Rows written before #435 hold such times until
// RepairSegmentTimes has run; as an error one failed every list of
// segments, and with that retention and the start.
type segmentTime struct {
	Time  time.Time
	Valid bool
}

func (t *segmentTime) Scan(v any) error {
	switch v := v.(type) {
	case nil:
		*t = segmentTime{}
		return nil
	case time.Time:
		*t = segmentTime{v, true}
		return nil
	case string:
		// As time.Time.String writes them: -0001-12-31 ..., 10000-01-01 ...
		if strings.HasPrefix(v, "-") {
			*t = segmentTime{MinSegmentTime, true}
			return nil
		}
		if strings.IndexByte(v, '-') > 4 {
			*t = segmentTime{MaxSegmentTime, true}
			return nil
		}
	}
	return fmt.Errorf("a segment's time is stored as %T %v", v, v)
}

// catalogTime is t as a segment row holds it, and as a range compared
// with one is bound: in UTC, and within MinSegmentTime and
// MaxSegmentTime. SQL compares times as text, which sorts by time only
// for years of four digits: "10000-" is less than "2026-" (#435).
func catalogTime(t time.Time) time.Time {
	switch {
	case t.Before(MinSegmentTime):
		return MinSegmentTime
	case t.After(MaxSegmentTime):
		return MaxSegmentTime
	}
	return t.UTC()
}

// RepairSegmentTimes writes the times of rows from before #435 that lie
// outside MinSegmentTime and MaxSegmentTime as the nearer of the two, and
// puts right the ones that start after they end, so that searches find
// those segments. It changes nothing in other rows, so it runs at every
// start, which also covers rows an older Logpond wrote after a downgrade.
// It returns the number of rows repaired.
//
// A row starts after it ends when a seal that was cut off was finished
// for a segment with an event dated 0001-01-01T00:00:00Z: the start of
// its window went in for that date, while its other events are earlier.
// Such a row starts at that date. In any other the two are swapped.
func (c *Catalog) RepairSegmentTimes(ctx context.Context) (int, error) {
	// As time.Time.String writes them: -0001-12-31 ..., 10000-01-01 ...
	const early, late = `'-*'`, `'[0-9][0-9][0-9][0-9][0-9]*'`
	var set, where []string
	var args []any
	for _, col := range []string{"time_start", "time_end", "window_start", "window_end"} {
		set = append(set, col+` = CASE WHEN `+col+` GLOB `+early+` THEN ? WHEN `+col+` GLOB `+late+` THEN ? ELSE `+col+` END`)
		where = append(where, col+` GLOB `+early+` OR `+col+` GLOB `+late)
		args = append(args, MinSegmentTime, MaxSegmentTime)
	}
	res, err := c.db.ExecContext(ctx, `UPDATE segments SET `+strings.Join(set, ", ")+` WHERE `+strings.Join(where, " OR "), args...)
	if err != nil {
		return 0, fmt.Errorf("repairing segment times: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	// After the years, since until then the text does not sort.
	const cutOff = `CASE WHEN time_start = COALESCE(window_start, time_start) THEN `
	res, err = c.db.ExecContext(ctx, `UPDATE segments SET
        time_start = `+cutOff+`? ELSE time_end END,
        time_end = `+cutOff+`time_end ELSE time_start END
        WHERE time_start > time_end`, time.Time{})
	if err != nil {
		return int(n), fmt.Errorf("repairing segment times: %w", err)
	}
	m, err := res.RowsAffected()
	return int(n + m), err
}
