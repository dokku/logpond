package ui

import (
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
	// OneIn is the sample's "1 in N".
	OneIn int64
	// NotShown is the matches not sent, with the queue drops estimated
	// to have matched; PausedNew the matches since the pause; Skipped
	// the events the queue dropped before the filter.
	NotShown, PausedNew, Skipped    int64
	RateCapN                        int64
	ByteCapText, BytesPerSecondText string
}

func tailStatusFrom(st ws.Status) tailStatusView {
	v := tailStatusView{
		Status:             st,
		OneIn:              1,
		NotShown:           int64(st.EventsDropped + st.QueueDroppedMatching),
		PausedNew:          int64(st.PausedDropped),
		Skipped:            int64(st.QueueDropped),
		RateCapN:           int64(st.RateCap),
		ByteCapText:        humanBytes(st.ByteCap),
		BytesPerSecondText: humanBytes(st.Sampling.BytesPerSecond),
	}
	if r := st.Sampling.Ratio; r > 0 && r < 1 {
		v.OneIn = int64(math.Round(1 / r))
	}
	return v
}

// NewHTMLStreamRenderer returns a Renderer implementation suitable for
// the /ui/query/stream WebSocket route. The cmd/logpond entry point
// instantiates a second ws.Server with this renderer so HTML fragments
// flow alongside the JSON-API stream.
func (s *Server) NewHTMLStreamRenderer() htmlStreamRenderer {
	return htmlStreamRenderer{tmpl: s.tmpl}
}
