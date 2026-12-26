package ui

import (
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/retention"
)

// #39: the rehydrate banner above the search results. When the search
// range overlaps archived segments that have no local file, the
// results-above-list slot says which part of the range is not in local
// storage and offers to rehydrate it through POST /api/rehydrate.

// The banner's icons (#123): an info circle for the offer, running, done
// and failed states, a warning triangle when the backend can't retrieve.
func init() {
	registerIcons(map[string]template.HTML{
		"info":           lucide(`<circle cx="12" cy="12" r="10"/><path d="M12 16v-4"/><path d="M12 8h.01"/>`),
		"triangle-alert": lucide(`<path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3"/><path d="M12 9v4"/><path d="M12 17h.01"/>`),
	})
}

// Banner states the server renders. The client adds "done" and
// "failed" once it has started a job.
const (
	rehydrateStateOffer       = "offer"
	rehydrateStateRunning     = "running"
	rehydrateStateUnsupported = "unsupported"
)

// rehydrateBannerView is the slot fragment's data, nil when every
// segment in the search range is local.
type rehydrateBannerView struct {
	State    string
	Headline string // "Older than 30d not in local storage."
	Span     string // "Apr 1-14", the archived part of the range (UTC)
	SpanISO  string // the exact span, for the tooltip
	Size     string // "~2.6 GB"
	Segments int
	// From and To are the time_range sent to POST /api/rehydrate.
	From string
	To   string
	// JobID, Completed and Total describe a rehydrate job that is
	// already working on the span (State == running).
	JobID     string
	Completed int
	Total     int
}

// Percent is the job's progress for the server-rendered bar.
func (b *rehydrateBannerView) Percent() int {
	if b.Total <= 0 {
		return 0
	}
	p := b.Completed * 100 / b.Total
	if p > 100 {
		p = 100
	}
	return p
}

// rehydrateBanner builds the banner for a search over [from, to). It
// costs one indexed catalog query, plus a query on the jobs table when
// part of the range is archived; it never reads segment data.
func (s *Server) rehydrateBanner(ctx context.Context, from, to time.Time) *rehydrateBannerView {
	if s.catalog == nil {
		return nil
	}
	segs, err := s.catalog.ArchivedOnlyInRange(ctx, from, to)
	if err != nil {
		s.logger.Warn("rehydrate banner: listing archived segments", "err", err)
		return nil
	}
	if len(segs) == 0 {
		return nil
	}
	// Only the part of the range is offered: a segment can hold an event
	// years away, and a rehydrate up to that event's time would download
	// every segment in between (#435).
	for i := range segs {
		if segs[i].TimeStart.Before(from) {
			segs[i].TimeStart = from
		}
		if segs[i].TimeEnd.After(to) {
			segs[i].TimeEnd = to
		}
	}
	supported := false
	if backend := archive.Resolve(s.archiveBackend); backend != nil {
		caps := backend.Capabilities()
		supported = caps.Name != "none" && caps.Retrieve
	}
	var running []catalog.Job
	if supported {
		running, err = s.catalog.ListUnfinishedJobs(ctx, jobs.TypeRehydrate)
		if err != nil {
			s.logger.Warn("rehydrate banner: listing rehydrate jobs", "err", err)
		}
	}
	return buildRehydrateBanner(segs, supported, running, s.retentionNow().Field(retention.FieldMaxAge).Value, time.Now().UTC())
}

// buildRehydrateBanner shapes the banner from archived-only segments
// (oldest first), whether the backend can retrieve, the unfinished
// rehydrate jobs, and the configured retention max_age.
func buildRehydrateBanner(segs []catalog.Segment, supported bool, running []catalog.Job, maxAge string, now time.Time) *rehydrateBannerView {
	if len(segs) == 0 {
		return nil
	}
	start, end := segs[0].TimeStart.UTC(), segs[0].TimeEnd.UTC()
	var size int64
	ids := make(map[string]bool, len(segs))
	for _, seg := range segs {
		if seg.TimeStart.Before(start) {
			start = seg.TimeStart.UTC()
		}
		if seg.TimeEnd.After(end) {
			end = seg.TimeEnd.UTC()
		}
		size += seg.SizeBytes
		ids[seg.ID] = true
	}
	// A lone event's segment starts and ends with it, and a rehydrate
	// takes no empty range.
	if !end.After(start) {
		if end.Before(catalog.MaxSegmentTime) {
			end = start.Add(time.Microsecond)
		} else {
			start = end.Add(-time.Microsecond)
		}
	}
	b := &rehydrateBannerView{
		State:    rehydrateStateOffer,
		Span:     rehydrateSpanLabel(start, end, now),
		SpanISO:  start.Format(time.RFC3339) + " to " + end.Format(time.RFC3339),
		Size:     "~" + rehydrateApproxBytes(size),
		Segments: len(segs),
		From:     start.Format(time.RFC3339Nano),
		To:       end.Format(time.RFC3339Nano),
	}
	// "Older than 30d" holds when retention's age cutoff explains the
	// whole span; otherwise (max_size eviction, no max_age) name the span.
	b.Headline = b.Span + " is not in local storage."
	if d, err := config.ParseDuration(maxAge); err == nil && d > 0 && !end.After(now.Add(-d)) {
		b.Headline = "Older than " + maxAge + " not in local storage."
	}
	if !supported {
		b.State = rehydrateStateUnsupported
		return b
	}
	for _, j := range running {
		var payload struct {
			Segments []string `json:"segments"`
		}
		if json.Unmarshal([]byte(j.PayloadJSON), &payload) != nil {
			continue
		}
		for _, id := range payload.Segments {
			if !ids[id] {
				continue
			}
			var p jobs.Progress
			if j.ProgressJSON.Valid {
				_ = json.Unmarshal([]byte(j.ProgressJSON.String), &p)
			}
			b.State = rehydrateStateRunning
			b.JobID = j.ID
			b.Completed = p.Completed
			b.Total = p.Total
			return b
		}
	}
	return b
}

// rehydrateSpanLabel names [start, end) in UTC as compactly as the
// mock does: "Apr 1-14", "Mar 28 - Apr 3", "Apr 1 10:00-14:00", with
// the year added when the span is not in now's year.
func rehydrateSpanLabel(start, end, now time.Time) string {
	last := end.Add(-time.Nanosecond) // end is exclusive
	year := ""
	if start.Year() != now.Year() || last.Year() != now.Year() {
		year = fmt.Sprintf(", %d", last.Year())
	}
	switch {
	case start.Year() != last.Year():
		return start.Format("Jan 2, 2006") + " - " + last.Format("Jan 2, 2006")
	case start.Truncate(time.Minute).Equal(last.Truncate(time.Minute)):
		// Within a minute, as from an event's own page.
		return start.Format("Jan 2 15:04") + year + " UTC"
	case start.YearDay() == last.YearDay():
		endClock := end.Format("15:04")
		if endClock == "00:00" {
			endClock = "24:00"
		}
		return start.Format("Jan 2 15:04") + "-" + endClock + year + " UTC"
	case start.Month() == last.Month():
		return fmt.Sprintf("%s %d-%d%s", start.Format("Jan"), start.Day(), last.Day(), year)
	default:
		return start.Format("Jan 2") + " - " + last.Format("Jan 2") + year
	}
}

// rehydrateApproxBytes formats n with one decimal in the largest unit
// that keeps it at or above 1 ("2.6 GB").
func rehydrateApproxBytes(n int64) string {
	units := []string{"B", "KB", "MB", "GB", "TB"}
	v := float64(n)
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	if i == 0 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}
