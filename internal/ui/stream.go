package ui

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ws"
)

// htmlStreamRenderer implements ws.Renderer for the /ui/query/stream
// endpoint. Each fan-out event becomes an oob-swap fragment that HTMX
// inserts at the top of the tail's list, a row that expands like a
// search row (#142). Each status frame becomes the counts beside the
// controls and the sampling, paused or queue banner (PRD §11.2).
type htmlStreamRenderer struct {
	tmpl *templates
}

func (r htmlStreamRenderer) Event(f ws.EventFrame) []byte {
	view := tailEventFromIngest(f.Event, f.ID)
	body, err := r.tmpl.render("fragments/tail_event.html", view)
	if err != nil {
		return nil
	}
	return body
}

func (r htmlStreamRenderer) Status(st ws.Status) []byte {
	body, err := r.tmpl.render("fragments/tail_status.html", tailStatusFrom(st))
	if err != nil {
		return nil
	}
	return body
}

// tailEventFromIngest is a tail row: the start of the message and the
// id its detail loads by. Attributes and raw are not sent; the row's
// first open loads them from /ui/event/{id}.
func tailEventFromIngest(ev ingest.Event, id string) eventView {
	v := eventView{
		Timestamp:        ev.Timestamp,
		TimestampDisplay: ev.Timestamp.UTC().Format("15:04:05.000"),
		TimestampISO:     ev.Timestamp.UTC().Format(time.RFC3339Nano),
		Source:           ev.Source,
		ID:               id,
		Tail:             true,
	}
	if ev.Service != "" {
		v.Service = ev.Service
		v.HasService = true
	}
	if ev.Level != "" {
		v.Level = ev.Level
		v.HasLevel = true
		v.LevelClass = levelClass(&ev.Level)
		v.LevelLabel = strings.ToUpper(ev.Level)
	}
	if ev.Message != "" {
		v.MessagePreview = previewText(ev.Message, previewBytes)
		v.HasMessage = true
		v.MessageBytes = int64(len(ev.Message))
		v.MessageCut = v.MessageBytes > rowMessageBytes
	}
	if ev.Host != "" {
		v.Host = ev.Host
		v.HasHost = true
	}
	return v
}

// tailStatusView is a status frame as the tail view shows it.
type tailStatusView struct {
	ws.Status
	// SampleText is how much of the matches the sample shows: "1 in 8",
	// or a percentage from 50% up (#142 review N1), or "" when none.
	SampleText string
	// NotShown is the matches not sent, with the queue drops estimated
	// to have matched; PausedNew the matches since the pause; Skipped
	// the events the queue dropped before the filter.
	NotShown, PausedNew, Skipped  int64
	RateCapN                      int64
	ByteCapText, MatchedBytesText string
}

func tailStatusFrom(st ws.Status) tailStatusView {
	return tailStatusView{
		Status:           st,
		SampleText:       sampleText(st.Sampling.Ratio),
		NotShown:         int64(st.EventsDropped + st.QueueDroppedMatching),
		PausedNew:        int64(st.PausedDropped),
		Skipped:          int64(st.QueueDropped),
		RateCapN:         int64(st.RateCap),
		ByteCapText:      humanBytes(st.ByteCap),
		MatchedBytesText: humanBytes(st.Sampling.MatchedBytesPerSecond),
	}
}

// sampleText says how much a sample of ratio shows: a percentage from
// 50% (capped at 99%, as some are left out), "1 in N" below it, and ""
// when nothing is shown.
func sampleText(ratio float64) string {
	switch {
	case ratio >= 0.5:
		return fmt.Sprintf("%d%%", min(99, int(math.Round(100*ratio))))
	case ratio > 0:
		return "1 in " + formatCount(int64(max(2, math.Round(1/ratio))))
	default:
		return ""
	}
}

// NewHTMLStreamRenderer returns a Renderer implementation suitable for
// the /ui/query/stream WebSocket route. The cmd/logpond entry point
// instantiates a second ws.Server with this renderer so HTML fragments
// flow alongside the JSON-API stream.
func (s *Server) NewHTMLStreamRenderer() htmlStreamRenderer {
	return htmlStreamRenderer{tmpl: s.tmpl}
}
