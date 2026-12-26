package api

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/query"
)

// GET /api/events/{id} (#142): the whole event an id from a search
// page names, never cut. ?part=raw returns its raw line as plain text.

func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/events/{id}", s.handleEvent)
	})
}

// eventMatchesHeader carries how many stored events fit the id, when
// more than one does.
const eventMatchesHeader = "X-Logpond-Event-Matches"

// eventSealingRetryAfter is the Retry-After of an event lookup's 503
// segment_sealing: a seal runs for minutes, longer for large events, so
// asking every few seconds only repeats the lookup's 1s wait.
const eventSealingRetryAfter = "30"

// eventResponse is the found event, with matches when more than one
// stored event fits the id.
type eventResponse struct {
	eventDTO
	Matches int `json:"matches,omitempty"`
}

func (s *Server) handleEvent(w http.ResponseWriter, r *http.Request) {
	// Events are logs that may be sensitive: nothing stays in the
	// browser's cache, found or not (#142 r2).
	w.Header().Set("Cache-Control", "private, no-store")
	if s.executor == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "query executor not configured", nil)
		return
	}
	part := r.URL.Query().Get("part")
	if part != "" && part != "raw" {
		writeError(w, http.StatusBadRequest, "bad_request", `part must be "raw"`, nil)
		return
	}
	res, err := s.executor.Event(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		s.writeEventError(w, err)
		return
	}
	if res.Matches > 1 {
		w.Header().Set(eventMatchesHeader, strconv.Itoa(res.Matches))
	}
	if part == "raw" {
		writeRaw(w, res.Event.Raw)
		return
	}
	out := eventResponse{eventDTO: toEventDTO(res.Event, 0)}
	if res.Matches > 1 {
		out.Matches = res.Matches
	}
	writeJSON(w, http.StatusOK, out)
}

// writeRaw sends a raw line as inert text: a browser opening it never
// sniffs it as HTML or runs anything in it.
func writeRaw(w http.ResponseWriter, raw string) {
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "sandbox; default-src 'none'; "+frameAncestors)
	h.Set("Content-Disposition", "inline")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(raw))
}

func (s *Server) writeEventError(w http.ResponseWriter, err error) {
	var archived *query.ArchivedError
	switch {
	case errors.Is(err, query.ErrInvalidEventID):
		writeError(w, http.StatusBadRequest, "invalid_event_id", "the event id is not valid", nil)
	case errors.Is(err, query.ErrEventNotFound):
		writeError(w, http.StatusNotFound, "event_not_found", "the event is no longer stored", nil)
	case errors.Is(err, query.ErrSegmentSealing):
		// The hour that may hold it is sealing: it can be read again
		// once the seal finishes (#142).
		w.Header().Set("Retry-After", eventSealingRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "segment_sealing",
			"the event's hour is being sealed; try again once the seal has finished", nil)
	case errors.Is(err, diskspace.ErrNeedsMemory):
		w.Header().Set("Retry-After", needsMemoryRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "segment_unavailable", needsMemoryMessage(err), nil)
	case errors.Is(err, diskspace.ErrSegmentUnavailable):
		w.Header().Set("Retry-After", segmentReopeningRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "segment_unavailable",
			"the event's hour cannot be read while the disk is full", nil)
	case errors.As(err, &archived):
		msg := "the event's segment is archived; rehydrate its time range to read it"
		if archived.Uncertain {
			msg = "the event was not found; it may be archived, so rehydrating this time range may bring it back"
		}
		writeError(w, http.StatusConflict, "event_archived", msg, map[string]any{
			"segments": archived.Segments,
			"from":     archived.From.UTC().Format(time.RFC3339Nano),
			"to":       archived.To.UTC().Format(time.RFC3339Nano),
		})
	default:
		s.writeQueryError(w, err)
	}
}
