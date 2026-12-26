package ui

import (
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// Large events (#142): a Search page's rows carry the start of message
// and an id; the rest of the event, its attributes and raw line, loads
// from /ui/event/{id} when a row first opens.

const (
	// rowMessageBytes is how much of message a page's row reads.
	rowMessageBytes = 4096
	// previewBytes is how much of it the row shows.
	previewBytes = 240
	// clampLines and clampBytes decide when the detail's message and
	// raw are clamped behind "Show all".
	clampLines = 12
	clampBytes = 2000
)

func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/ui/event/{id}", s.handleEventDetail)
	})
}

// previewText is s cut to n bytes on a character boundary, with an
// ellipsis when anything was cut.
func previewText(s string, n int64) string {
	cut := query.CutText(s, n)
	if len(cut) == len(s) {
		return s
	}
	return cut + "…"
}

// SizeTag is the row's size label ("32.1 KB") when the page cut its
// message, so a long event stands out before it is opened.
func (v eventView) SizeTag() string {
	if !v.MessageCut {
		return ""
	}
	return humanBytes(v.MessageBytes)
}

// DetailURL is the row's detail, loaded on its first open.
func (v eventView) DetailURL() string {
	if v.ID == "" {
		return ""
	}
	return "/ui/event/" + url.PathEscape(v.ID)
}

// RawURL opens the raw line as plain text.
func (v eventView) RawURL() string {
	if v.ID == "" {
		return ""
	}
	return "/api/events/" + url.PathEscape(v.ID) + "?part=raw"
}

// clamped reports whether a block of text is long enough to clamp.
func clamped(s string) bool {
	return len(s) > clampBytes || strings.Count(s, "\n") >= clampLines
}

// MessageClamped and RawClamped say whether the detail clamps them.
func (v eventView) MessageClamped() bool { return clamped(v.Message) }
func (v eventView) RawClamped() bool     { return clamped(v.Raw) }

// MessageSize and RawSize label the "Show all" buttons.
func (v eventView) MessageSize() string { return humanBytes(int64(len(v.Message))) }
func (v eventView) RawSize() string     { return humanBytes(int64(len(v.Raw))) }

// eventDetailView is the body of fragments/event_detail.html: the
// event, or a notice in its place.
type eventDetailView struct {
	Event   eventView
	Found   bool
	Matches int
	// Notice is the state shown instead of the event: gone, archived,
	// busy or error; Message is its text.
	Notice  string
	Message string
	// RetryURL re-issues the request (busy and error).
	RetryURL string
	// Rehydrate is the archived range's rehydrate banner, which admins
	// can start from here and viewers are told to ask an admin about.
	Rehydrate *rehydrateBannerView
	IsAdmin   bool
}

func (s *Server) handleEventDetail(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	view := eventDetailView{IsAdmin: s.isAdmin(r), RetryURL: r.URL.RequestURI()}
	if s.executor == nil {
		s.renderError(w, http.StatusServiceUnavailable, "unavailable", "query engine not configured")
		return
	}
	res, err := s.executor.Event(r.Context(), chi.URLParam(r, "id"))
	var archived *query.ArchivedError
	switch {
	case err == nil:
		view.Event = toEventView(res.Event)
		view.Found = true
		view.Matches = res.Matches
	case errors.As(err, &archived):
		view.Notice = "archived"
		view.Message = "This event's hour is archived."
		if archived.Uncertain {
			view.Message = "This event was not found. Its hour may be archived."
		}
		view.Rehydrate = s.rehydrateBanner(r.Context(), archived.From, archived.To)
	default:
		view.Notice, view.Message = eventNotice(err)
		if view.Notice == "error" {
			// The detail can name files under the data directory: it
			// goes to the log, not the page.
			s.logger.Warn("ui event fetch failed", "err", err)
		}
	}
	// The detail swaps in only on a 2xx, so every notice answers 200.
	s.renderHTML(w, "fragments/event_detail.html", view, http.StatusOK)
}

// eventNotice is the notice for a lookup error other than archived:
// "gone" and "invalid" are final, "busy" and "error" offer Retry.
func eventNotice(err error) (notice, message string) {
	switch {
	case errors.Is(err, query.ErrInvalidEventID):
		return "invalid", "This event's link is not valid."
	case errors.Is(err, query.ErrEventNotFound):
		return "gone", "This event is no longer stored."
	case errors.Is(err, query.ErrSealedReadsBusy):
		return "busy", "Searches are busy, so the event could not be read."
	case errors.Is(err, query.ErrSegmentSealing):
		return "busy", "This event's hour is being sealed; try again in a few minutes."
	case errors.Is(err, diskspace.ErrNeedsMemory):
		return "busy", "This event's hour could not be opened with the memory Logpond has. Its events are kept."
	case errors.Is(err, diskspace.ErrSegmentUnavailable):
		return "busy", "This event's hour can't be read while the disk is full."
	case errors.As(err, new(*query.WrongColumnsError)):
		return "busy", "This event's hour is in a file that can't be read. The Admin view's Segments tab says why."
	case errors.Is(err, segments.ErrSegmentReopening):
		return "busy", "This event's hour is being reopened; try again in a few seconds."
	default:
		return "error", "The event could not be read."
	}
}
