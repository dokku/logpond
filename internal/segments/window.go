package segments

import (
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// DefaultWindow is the segment window used when none is given, the
// default of segment_window.
const DefaultWindow = time.Hour

// WindowBounds returns the catalog.WindowFunc for windows of width w
// (#231): a window id or a late id (<window>-late-<n>, #204 and #229)
// names [start, start+w). A width of zero or less is taken as
// DefaultWindow, so a window is never empty.
func WindowBounds(w time.Duration) catalog.WindowFunc {
	if w <= 0 {
		w = DefaultWindow
	}
	return func(id string) (time.Time, time.Time, bool) {
		start, err := ParseSealedID(id)
		if err != nil {
			return time.Time{}, time.Time{}, false
		}
		return start, start.Add(w), true
	}
}

// ImportWindow returns the window an imported segment's catalog row
// takes (#231), in the order the startup backfill uses: the manifest's
// window when it has one, else the window its id names for width w,
// else its events' bounds.
func ImportWindow(m Manifest, w time.Duration) (start, end time.Time) {
	if !m.WindowStart.IsZero() && !m.WindowEnd.IsZero() {
		return m.WindowStart.UTC(), m.WindowEnd.UTC()
	}
	if s, e, ok := WindowBounds(w)(m.SegmentID); ok {
		return s, e
	}
	return m.TimeStart.UTC(), m.TimeEnd.UTC()
}

// windowOf returns the window id names under the manager's width, or
// lo..hi when the id names none.
func (m *Manager) windowOf(id string, lo, hi time.Time) (time.Time, time.Time) {
	if s, e, ok := WindowBounds(m.window)(id); ok {
		return s, e
	}
	return lo, hi
}
