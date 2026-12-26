package catalog

import (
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
// time it does read. An import, or an event a sealed segment holds, could
// put one there, and as an error it failed every list of segments, and
// with that retention and the start.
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
