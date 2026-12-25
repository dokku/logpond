package extraction

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/ingest"
)

// Limits of a preview.
const (
	SampleSize    = 20        // stored events sampled
	SampleMaxRaw  = 64 << 10  // bytes of one stored line that are kept
	MaxLines      = 50        // pasted lines
	MaxLinesBytes = 256 << 10 // bytes of pasted lines in all

	pinMaxAge     = time.Hour
	pinNoneMaxAge = 60 * time.Second
)

// Sample windows.
const (
	Window24h  = "24h"
	Window7d   = "7d"
	WindowNone = "none" // nothing in the last 7 days
)

// Sample is one stored event's line.
type Sample struct {
	Raw       string
	Timestamp time.Time
	// TooLarge: the stored line is longer than the sampler keeps, so it
	// can't be extracted again.
	TooLarge bool
}

// SamplePin fixes which stored events an edit session previews: the
// search's upper bound and the window it ended on. The zero value asks
// for a fresh sample.
type SamplePin struct {
	To     time.Time
	Window string
}

// IsZero reports whether p asks for a fresh sample.
func (p SamplePin) IsZero() bool { return p.Window == "" && p.To.IsZero() }

// Errors a Sampler returns for a search that didn't fail outright.
// Samples returned with one are still used.
var (
	ErrSamplesUnavailable = errors.New("some segments are unavailable")
	ErrSamplesTooLarge    = errors.New("the search was too large")
)

// Sampler finds a source's latest stored events. With a zero pin it
// takes now as the upper bound, searches the last 24 hours and then the
// last 7 days when that gives fewer than n, and returns the pin it
// ended on. With a pin it runs exactly one search for it. It is never
// called for a "none" pin.
type Sampler interface {
	Latest(ctx context.Context, source string, n, maxRaw int, pin SamplePin) ([]Sample, SamplePin, error)
}

// LimitError: the pasted lines are over a limit.
type LimitError struct{ Message string }

func (e *LimitError) Error() string { return e.Message }

// PreviewOptions is one preview request.
type PreviewOptions struct {
	// Fields are proposed UI rules: they replace the same fields of the
	// rules in effect. Nil previews the rules as they are.
	Fields map[string][]string
	// Version previews a stored version's rule set instead.
	Version int
	// Lines are pasted JSON lines.
	Lines []string
	// Limit is how many stored events to sample, 1 to SampleSize; 0
	// means SampleSize.
	Limit int
	// Pin is the sample the editor is showing; zero for a fresh one.
	Pin SamplePin
	// NoStored skips the stored sample.
	NoStored bool
}

// PreviewPath is one path of a field after the proposed rules, with how
// many previewed events it gave the value for.
type PreviewPath struct {
	Path string
	Hits int
	// Stored is the path's position in the proposed list as written.
	Stored int
}

// PreviewField is one field's totals.
type PreviewField struct {
	Field        string
	Origin       string
	OriginBefore string
	Paths        []PreviewPath
	// Matched counts the previewed events (stored and pasted) where a
	// path gave the value; Total is how many were previewed.
	Matched int
	Total   int
	// PastedMatched and PastedTotal are the part of Matched and Total
	// that came from pasted lines, which have no "before".
	PastedMatched int
	PastedTotal   int
	// MatchedBefore and TotalBefore are the same for the rules in
	// effect, over the stored events only.
	MatchedBefore int
	TotalBefore   int
	// Fallback is what the field takes when no path matches.
	Fallback string
}

// PreviewValue is one field of one event.
type PreviewValue struct {
	Field          string
	Before         string
	After          string
	PathBefore     string
	Path           string
	FallbackBefore string
	Fallback       string
	Changed        bool
}

// PreviewEvent is one previewed line.
type PreviewEvent struct {
	Pasted bool
	// Timestamp is the stored event's timestamp; zero for a pasted line.
	Timestamp time.Time
	Raw       string
	// Error says why the line wasn't extracted.
	Error    string
	TooLarge bool
	Fields   []PreviewValue
	Changed  bool
	Missed   bool
}

// SampleInfo describes the stored sample of a result.
type SampleInfo struct {
	To     time.Time
	Window string
	Count  int
	// Repinned: the request's pin was not usable, so the sample is a
	// fresh one.
	Repinned bool
}

// PreviewResult is what a preview answers.
type PreviewResult struct {
	Source   string
	Revision int
	Fields   []PreviewField
	Events   []PreviewEvent
	Sample   SampleInfo
	// SamplesError says the stored events couldn't be read (in full).
	SamplesError string
	// Total counts the events that were extracted; Changed those where
	// any field changed; Missed those where a field that has paths took its fallback.
	Total    int
	Changed  int
	Missed   int
	TooLarge int
}

// Field returns one field's totals.
func (r PreviewResult) Field(name string) PreviewField {
	for _, f := range r.Fields {
		if f.Field == name {
			return f
		}
	}
	return PreviewField{Field: name}
}

// validPin reports whether a pin from a request can be used at now.
func validPin(p SamplePin, now time.Time) bool {
	limit := pinMaxAge
	switch p.Window {
	case Window24h, Window7d:
	case WindowNone:
		limit = pinNoneMaxAge
	default:
		return false
	}
	if p.To.IsZero() || p.To.After(now) {
		return false
	}
	return now.Sub(p.To) <= limit
}

func fallbackOf(field string) string {
	switch field {
	case "timestamp":
		return ingest.FallbackIngestTime
	case "level":
		return ingest.FallbackInfo
	}
	return ingest.FallbackEmpty
}

func eventValue(ev ingest.Event, field string) string {
	switch field {
	case "timestamp":
		return ev.Timestamp.UTC().Format(time.RFC3339Nano)
	case "level":
		return ev.Level
	case "message":
		return ev.Message
	case "service":
		return ev.Service
	case "host":
		return ev.Host
	}
	return ""
}

// side is one rule set compiled for a preview.
type side struct {
	paths   map[string][]EffPath
	origins map[string]string
	parsed  map[string][]fieldpath.Path
	ex      *ingest.Extractor
}

func newSide(base Base, ui map[string][]string, now time.Time) side {
	paths, origins := base.Effective(ui)
	s := side{paths: paths, origins: origins, parsed: map[string][]fieldpath.Path{}}
	for f, list := range paths {
		for _, p := range list {
			pp, _ := fieldpath.Parse(p.Path)
			s.parsed[f] = append(s.parsed[f], pp)
		}
	}
	// Built for this preview, never the extractor ingest uses, with one
	// clock for both sides so a timestamp fallback is the same moment.
	s.ex = ingest.NewExtractor(ingest.SourceSpec{Name: base.Source, Extract: Spec(paths)})
	s.ex.Now = func() time.Time { return now }
	return s
}

// Preview extracts a source's latest stored events, and any pasted
// lines, with the rules in effect and with proposed ones, and reports
// what each field would hold. It takes the registry's lock only to copy
// the rules; the search runs without it. Nothing it reads is stored or
// logged.
func (r *Registry) Preview(ctx context.Context, sampler Sampler, source string, opts PreviewOptions) (PreviewResult, error) {
	in, err := r.Snapshot(source, opts.Version)
	if err != nil {
		return PreviewResult{}, err
	}
	r.mu.Lock()
	now := r.now()
	r.mu.Unlock()
	return preview(ctx, sampler, in, opts, now)
}

func preview(ctx context.Context, sampler Sampler, in PreviewInput, opts PreviewOptions, now time.Time) (PreviewResult, error) {
	if len(opts.Lines) > MaxLines {
		return PreviewResult{}, &LimitError{Message: fmt.Sprintf("A preview takes at most %d pasted lines; this one has %d.", MaxLines, len(opts.Lines))}
	}
	size := 0
	for _, l := range opts.Lines {
		size += len(l)
	}
	if size > MaxLinesBytes {
		return PreviewResult{}, &LimitError{Message: fmt.Sprintf("A preview takes at most %d KiB of pasted lines; these are %d KiB.", MaxLinesBytes>>10, (size+1023)>>10)}
	}
	proposed := cloneFields(in.UI)
	switch {
	case opts.Version != 0:
		proposed = cloneFields(in.Version)
	case opts.Fields != nil:
		var errs []FieldError
		for _, f := range Fields {
			if list, ok := opts.Fields[f]; ok && list == nil {
				errs = append(errs, FieldError{Field: f, Index: -1, Message: "Give a list of paths."})
			}
		}
		if errs = append(errs, Validate(opts.Fields)...); len(errs) > 0 {
			return PreviewResult{}, &InvalidError{Errors: errs}
		}
		var locked []string
		for _, f := range Fields {
			if _, ok := opts.Fields[f]; ok && in.Base.ConfigSets(f) {
				locked = append(locked, f)
			}
		}
		if len(locked) > 0 {
			return PreviewResult{}, &ConfigFieldError{Fields: locked, Origin: in.Base.ConfigOrigin}
		}
		for f, list := range opts.Fields {
			proposed[f] = append([]string{}, list...)
		}
	}

	res := PreviewResult{Source: in.Base.Source, Revision: in.Revision}
	var samples []Sample
	if !opts.NoStored && sampler != nil {
		limit := opts.Limit
		if limit <= 0 || limit > SampleSize {
			limit = SampleSize
		}
		pin := opts.Pin
		if !pin.IsZero() && !validPin(pin, now) {
			pin = SamplePin{}
			res.Sample.Repinned = true
		}
		if pin.Window == WindowNone {
			res.Sample.To, res.Sample.Window = pin.To, pin.Window
		} else {
			got, used, err := sampler.Latest(ctx, in.Base.Source, limit, SampleMaxRaw, pin)
			if ctx.Err() != nil {
				return PreviewResult{}, ctx.Err()
			}
			switch {
			case err == nil:
			case errors.Is(err, ErrSamplesUnavailable):
				res.SamplesError = "Couldn't read stored events: some segments are unavailable."
			case errors.Is(err, ErrSamplesTooLarge):
				res.SamplesError = "Couldn't read stored events: the search was too large."
			default:
				res.SamplesError = "Couldn't read stored events: the search failed."
			}
			samples = got
			res.Sample.To, res.Sample.Window = used.To, used.Window
		}
		res.Sample.Count = len(samples)
	}

	before := newSide(in.Base, in.UI, now)
	after := newSide(in.Base, proposed, now)
	stats := map[string]*PreviewField{}
	for _, f := range Fields {
		pf := &PreviewField{Field: f, Origin: after.origins[f], OriginBefore: before.origins[f], Fallback: fallbackOf(f), Paths: []PreviewPath{}}
		for _, p := range after.paths[f] {
			pf.Paths = append(pf.Paths, PreviewPath{Path: p.Path, Stored: p.Stored})
		}
		stats[f] = pf
	}

	one := func(raw string, pasted bool, ts time.Time) PreviewEvent {
		pe := PreviewEvent{Pasted: pasted, Timestamp: ts, Raw: raw}
		evA, trA, err := after.ex.ExtractTrace([]byte(raw))
		if err != nil {
			pe.Error = "Not a JSON object: ingest would skip this line."
			return pe
		}
		var evB ingest.Event
		var trB ingest.Trace
		if !pasted {
			evB, trB, _ = before.ex.ExtractTrace([]byte(raw))
		}
		res.Total++
		for _, f := range Fields {
			st := stats[f]
			a := trA.Field(f)
			pv := PreviewValue{Field: f, Fallback: a.Fallback}
			st.Total++
			if pasted {
				st.PastedTotal++
				if a.Index >= 0 {
					st.PastedMatched++
				}
			}
			if a.Index >= 0 {
				pv.After = eventValue(evA, f)
				pv.Path = after.paths[f][a.Index].Path
				st.Matched++
				st.Paths[a.Index].Hits++
			} else {
				// A field with no paths can't match, so it isn't a miss:
				// only a field whose paths all failed on this event is.
				if len(after.paths[f]) > 0 {
					pe.Missed = true
				}
				if f == "level" {
					pv.After = "info"
				}
			}
			if !pasted {
				b := trB.Field(f)
				pv.FallbackBefore = b.Fallback
				st.TotalBefore++
				if b.Index >= 0 {
					pv.Before = eventValue(evB, f)
					pv.PathBefore = before.paths[f][b.Index].Path
					st.MatchedBefore++
				} else if f == "level" {
					pv.Before = "info"
				}
				switch {
				case a.Index >= 0 && b.Index >= 0:
					pv.Changed = pv.After != pv.Before || !after.parsed[f][a.Index].Equal(before.parsed[f][b.Index])
				default:
					pv.Changed = a.Fallback != b.Fallback
				}
				if pv.Changed {
					pe.Changed = true
				}
			}
			pe.Fields = append(pe.Fields, pv)
		}
		if pe.Changed {
			res.Changed++
		}
		if pe.Missed {
			res.Missed++
		}
		return pe
	}

	for _, s := range samples {
		if s.TooLarge {
			res.TooLarge++
			res.Events = append(res.Events, PreviewEvent{Timestamp: s.Timestamp, TooLarge: true, Error: "Too large to preview."})
			continue
		}
		res.Events = append(res.Events, one(s.Raw, false, s.Timestamp))
	}
	for _, l := range opts.Lines {
		res.Events = append(res.Events, one(l, true, time.Time{}))
	}
	for _, f := range Fields {
		res.Fields = append(res.Fields, *stats[f])
	}
	return res, nil
}
