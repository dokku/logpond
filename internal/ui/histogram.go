package ui

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// Event-count histogram (PRD §7.12.5). The results-above-list slot loads
// /ui/query/histogram once the results are on the page, with the same
// form fields as the search, so the strip never delays the results. The
// fragment is a server-drawn SVG; 46-histogram.js adds the tooltip,
// drag-to-zoom and keyboard control.

func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Post("/ui/query/histogram", s.handleHistogram)
	})
}

// histogramBarHeight is the tallest bar, in the SVG's 32-unit height.
const histogramBarHeight = 30

// histogramView is the data for fragments/histogram.html. Times are UTC
// epoch milliseconds, which 46-histogram.js formats in the page's
// Local/UTC mode.
type histogramView struct {
	From, To, Interval int64
	Total, Max         int64
	Bars               []histogramBar
	counts             []string
}

// histogramBar is one non-empty bucket, in the SVG's 1000 x 32 viewBox.
type histogramBar struct {
	Index      int
	X, W, Y, H string
}

func newHistogramView(res query.HistogramResult) histogramView {
	v := histogramView{
		From:     res.From.UnixMilli(),
		To:       res.To.UnixMilli(),
		Interval: res.Interval.Milliseconds(),
		Total:    res.Total,
	}
	for _, b := range res.Buckets {
		v.Max = max(v.Max, b.Count)
		v.counts = append(v.counts, strconv.FormatInt(b.Count, 10))
	}
	span := float64(v.To - v.From)
	for i, b := range res.Buckets {
		if b.Count == 0 {
			continue
		}
		x := float64(b.Start.UnixMilli()-v.From) / span * 1000
		w := float64(b.End.Sub(b.Start).Milliseconds()) / span * 1000
		// At least one unit tall, so a bucket of one event in a busy
		// range still shows.
		h := max(float64(b.Count)/float64(v.Max)*histogramBarHeight, 1)
		v.Bars = append(v.Bars, histogramBar{
			Index: i,
			// A gap of 15% of the bucket between bars.
			X: svgNum(x + w*0.075),
			W: svgNum(w * 0.85),
			Y: svgNum(32 - h),
			H: svgNum(h),
		})
	}
	return v
}

// Counts is the comma-separated count per bucket, in order.
func (v histogramView) Counts() string { return strings.Join(v.counts, ",") }

// Summary is the strip's text alternative before the script rewrites it
// in the page's time zone.
func (v histogramView) Summary() string {
	return fmt.Sprintf("%s matching events in %d buckets.", formatCount(v.Total), len(v.counts))
}

func svgNum(f float64) string { return strconv.FormatFloat(f, 'f', 2, 64) }

func (s *Server) handleHistogram(w http.ResponseWriter, r *http.Request) {
	if !s.parseQueryForm(w, r) {
		return
	}
	in := readQueryForm(r)
	req, err := s.buildQueryRequest(in, 1)
	if err != nil || s.executor == nil {
		// The search itself reports a bad form; the strip just stays empty.
		w.WriteHeader(http.StatusOK)
		return
	}
	if from, to, ok := pinnedRange(r, in.TimePreset); ok {
		req.From, req.To = from, to
	}
	res, err := s.executor.Histogram(r.Context(), req)
	if errors.Is(err, segments.ErrSegmentReopening) {
		s.renderReopening(w, err)
		return
	}
	if errors.Is(err, query.ErrSealedReadsBusy) {
		s.renderBusy(w)
		return
	}
	if errors.Is(err, query.ErrTimestampCheck) {
		s.renderTimestampCheckBusy(w)
		return
	}
	if err != nil {
		if query.Expected(err) {
			s.logger.Debug("histogram failed", "err", err)
		} else {
			s.logger.Error("ui histogram failed", "err", err)
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	if res.Total == 0 {
		w.WriteHeader(http.StatusOK)
		return
	}
	s.renderHTML(w, "fragments/histogram.html", newHistogramView(res), http.StatusOK)
}

// The results pin their range for the histogram (#269). A preset range
// resolves against the clock, and the histogram is sent after the
// results are on the page, so it used to cover a slightly later range
// than the list; with the search's exact bounds it covers the same one,
// and can reuse what the search read of a sealed segment. The search
// form never carries a pin, so a new search, a facet click or a refresh
// resolves the preset again.

// histogramPin is the hx-vals of the results' histogram loader: the
// range the results were read over, with nanoseconds, or "" when the
// results have none.
func histogramPin(e exportSearch) string {
	if !e.Ready() {
		return ""
	}
	b, _ := json.Marshal(map[string]string{
		"pinned_from": query.JSONTime(e.From).Format(time.RFC3339Nano),
		"pinned_to":   query.JSONTime(e.To).Format(time.RFC3339Nano),
	})
	return string(b)
}

// HistogramPin is histogramPin of the results shown.
func (v resultsView) HistogramPin() string { return histogramPin(v.Export) }

// pinnedRange is the pinned range a histogram request carries, used in
// place of a preset's: both bounds must parse and to must be after
// from. A custom range already sends its bounds and ignores a pin.
func pinnedRange(r *http.Request, preset string) (from, to time.Time, ok bool) {
	if preset == "custom" {
		return from, to, false
	}
	from, ferr := time.Parse(time.RFC3339Nano, r.PostFormValue("pinned_from"))
	to, terr := time.Parse(time.RFC3339Nano, r.PostFormValue("pinned_to"))
	if ferr != nil || terr != nil || !to.After(from) {
		return time.Time{}, time.Time{}, false
	}
	return from.UTC(), to.UTC(), true
}
