package ui

import (
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/segments"
)

// unopenedView is one open segment that needs more memory to open, for
// the notice on the Admin view's Segments tab (#443).
type unopenedView struct {
	ID string
	// Need is the memory limit it is estimated to need, "" when that is
	// not known; Given the most Logpond could give it. Both are in the
	// setting's unit.
	Need, Given string
	Since       string // "" for one about to be closed
	NextTry     string // "" for the next seal pass
	// Deaths is set, and Marker names the file to delete, when the
	// process ended during the last tries.
	Deaths int
	Marker string
	// Waits is set for one that opens in its turn.
	Waits bool
}

func viewUnopened(u segments.UnopenedSegment) unopenedView {
	v := unopenedView{ID: u.ID, Given: limits.FormatMB(u.GivenBytes), Deaths: u.Deaths, Marker: u.Marker, Waits: u.Waits}
	if !u.Since.IsZero() {
		v.Since = u.Since.UTC().Format("2006-01-02 15:04 UTC")
	}
	if !u.NextTry.IsZero() && !u.Waits {
		v.NextTry = u.NextTry.UTC().Format("15:04 UTC")
	}
	if u.NeedBytes > 0 {
		v.Need = limits.FormatMB(u.NeedBytes)
	}
	return v
}

func (s *Server) unopenedNotice(view string) []unopenedView {
	if view != "admin" {
		return nil
	}
	var out []unopenedView
	for _, u := range s.executor.Unopened() {
		out = append(out, viewUnopened(u))
	}
	return out
}
