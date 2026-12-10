package audit

import (
	"database/sql"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// Failure flood controls (section 14c of the #157 plan): identical
// failures merge inside a 60-second window, at most maxWindows windows
// are open, and at most maxRowsPerMinute failure rows are written a
// minute. What is held back is counted in one audit.failures_suppressed
// row a minute.
const (
	windowDur        = 60 * time.Second
	maxWindows       = 4096
	maxRowsPerMinute = 120
)

type window struct {
	opened      time.Time
	row         catalog.AuditEvent
	repeats     int
	firstRepeat time.Time
	lastAt      time.Time
}

type aggregator struct {
	windows    map[string]*window
	minute     time.Time
	written    int
	suppressed map[string]int64 // status class ("4xx", "5xx", "other") -> count
}

func newAggregator() *aggregator {
	return &aggregator{windows: map[string]*window{}, suppressed: map[string]int64{}}
}

func statusClass(status int) string {
	switch {
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	default:
		return "other"
	}
}

// add takes one failure and returns the rows to write now.
func (a *aggregator) add(row catalog.AuditEvent, key string, now time.Time) []catalog.AuditEvent {
	out := a.rollMinute(now)
	if w, ok := a.windows[key]; ok {
		if now.Sub(w.opened) < windowDur {
			w.repeats++
			if w.repeats == 1 {
				w.firstRepeat = row.At
			}
			w.lastAt = row.At
			return out
		}
		out = append(out, a.close(w)...)
		delete(a.windows, key)
	}
	if len(a.windows) >= maxWindows {
		a.suppressed[statusClass(row.Status)]++
		return out
	}
	a.windows[key] = &window{opened: now, row: row}
	return append(out, a.emit(row)...)
}

// tick closes expired windows (every window with closeAll) and returns
// the rows to write.
func (a *aggregator) tick(now time.Time, closeAll bool) []catalog.AuditEvent {
	out := a.rollMinute(now)
	for k, w := range a.windows {
		if closeAll || now.Sub(w.opened) >= windowDur {
			out = append(out, a.close(w)...)
			delete(a.windows, k)
		}
	}
	if closeAll {
		out = append(out, a.suppressedRow(now)...)
	}
	return out
}

// close returns the summary row for a window with repeats: repeat_count
// is the number of repeats after the first row.
func (a *aggregator) close(w *window) []catalog.AuditEvent {
	if w.repeats == 0 {
		return nil
	}
	r := w.row
	r.At = w.firstRepeat
	r.RepeatCount = w.repeats
	r.LastAt = sql.NullTime{Time: w.lastAt.UTC(), Valid: true}
	return a.emit(r)
}

func (a *aggregator) emit(r catalog.AuditEvent) []catalog.AuditEvent {
	if a.written >= maxRowsPerMinute {
		a.suppressed[statusClass(r.Status)] += int64(max(r.RepeatCount, 1))
		return nil
	}
	a.written++
	return []catalog.AuditEvent{r}
}

func (a *aggregator) rollMinute(now time.Time) []catalog.AuditEvent {
	m := now.Truncate(time.Minute)
	if m.Equal(a.minute) {
		return nil
	}
	out := a.suppressedRow(now)
	a.minute = m
	a.written = 0
	return out
}

func (a *aggregator) suppressedRow(now time.Time) []catalog.AuditEvent {
	var total int64
	details := map[string]any{}
	for class, n := range a.suppressed {
		total += n
		details[class] = n
	}
	if total == 0 {
		return nil
	}
	details["total"] = total
	a.suppressed = map[string]int64{}
	return []catalog.AuditEvent{{
		At: now.UTC(), ActorName: "system", ActorKind: KindSystem, AuthMethod: MethodNone,
		Action: "audit.failures_suppressed", Outcome: OutcomeFailure, DetailsJSON: encodeDetails(details), RepeatCount: 1,
	}}
}
