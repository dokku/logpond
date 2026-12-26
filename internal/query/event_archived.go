package query

import (
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// archivedError is the answer for id's event in the archived segs. Its
// range is the second the event is in and not the segments' own bounds,
// which one far-off event stretches over every other segment (#435). For
// an event past the years a catalog row holds it is the end of the row's
// bounds that stands for it, so a rehydrate of the range always takes in
// the segments.
func archivedError(id eventID, segs ...catalog.Segment) *ArchivedError {
	ae := &ArchivedError{Uncertain: id.segment == ""}
	for i, s := range segs {
		ae.Segments = append(ae.Segments, s.ID)
		at := time.UnixMicro(id.ts).UTC()
		if at.Before(s.TimeStart) {
			at = s.TimeStart.UTC()
		}
		if at.After(s.TimeEnd) {
			at = s.TimeEnd.UTC()
		}
		from := at.Truncate(time.Second)
		to := from.Add(time.Second)
		if to.After(catalog.MaxSegmentTime) {
			to = catalog.MaxSegmentTime
		}
		if i == 0 || from.Before(ae.From) {
			ae.From = from
		}
		if i == 0 || to.After(ae.To) {
			ae.To = to
		}
	}
	return ae
}
