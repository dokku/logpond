package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/segments"
)

// #392: sealing the open segments on demand. The route is under
// /api/admin, so it is an admin write (rule 5) that an admin API token
// may call; `logpond seal` does.
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Post("/api/admin/segments/seal", s.handleSealSegments)
	})
}

// Sealer seals every open segment now and waits for the outcome
// (segments.Manager.SealNow).
type Sealer interface {
	SealNow(ctx context.Context, watch segments.SealWatch) ([]segments.SealResult, error)
}

const (
	sealRequest = "POST /api/admin/segments/seal"
	// sealBusyRetryAfter is the Retry-After of a 429 seal_busy while too
	// many calls wait: seals take tens of seconds to minutes.
	sealBusyRetryAfter = "30"
)

type sealResultView struct {
	ID      string       `json:"id"`
	Status  string       `json:"status"`
	Segment *segmentView `json:"segment"`
	Error   *string      `json:"error"`
}

type sealResponse struct {
	Segments []sealResultView `json:"segments"`
	Message  string           `json:"message"`
}

// auditSeal returns the watch that records a request's seals in the audit
// log as two entries: segment.seal_requested when the request is
// accepted, with the ids it waits for, and segment.seal with each id's
// outcome when the last one is known. Both are written at once and never
// merged, by the handler and the seal loop, so they are there when the
// client hangs up, when some seals fail and when Logpond stops. They
// replace the request's own entry, which knows only the answer sent.
// SealNow calls Ended only once Accepted has returned, and the outcome's
// time is never before the request's, even when the clock goes back in
// between (#415).
func (s *Server) auditSeal(ctx context.Context) segments.SealWatch {
	actor := audit.ActorFrom(ctx)
	record := func(e audit.Event) {
		e.Actor = &actor
		e.Target = audit.Target{Type: "segment"}
		e.Request, e.Pattern, e.Unmerged = sealRequest, sealRequest, true
		s.audit.Record(ctx, e)
	}
	var asked time.Time
	return segments.SealWatch{
		Caller: audit.ActorKey(actor),
		Accepted: func(ids []string) {
			audit.Skip(ctx)
			asked = s.audit.Now()
			record(audit.Event{At: asked, Action: "segment.seal_requested", Status: http.StatusAccepted,
				Details: map[string]any{"requested": ids}})
		},
		Ended: func(results []segments.SealResult, err error) {
			e := audit.Event{Action: "segment.seal", Status: http.StatusOK, Details: sealDetails(results)}
			switch {
			case err != nil:
				e.Outcome, e.Status, e.Code = audit.OutcomeFailure, http.StatusServiceUnavailable, "shutting_down"
			case e.Details["error"] != nil:
				e.Outcome, e.Status, e.Code = audit.OutcomeFailure, http.StatusInternalServerError, "seal_failed"
			}
			if e.At = s.audit.Now(); e.At.Before(asked) {
				e.At = asked
			}
			record(e)
		},
	}
}

// sealDetails is the audit details for a request's outcomes: the ids by
// status, and the first failure, cut so that it can't crowd out the ids.
func sealDetails(results []segments.SealResult) map[string]any {
	sealed, empty, failed := []string{}, []string{}, []string{}
	d := map[string]any{}
	for _, res := range results {
		switch res.Status {
		case segments.SealStatusSealed:
			sealed = append(sealed, res.ID)
		case segments.SealStatusEmpty:
			empty = append(empty, res.ID)
		default:
			failed = append(failed, res.ID)
			if d["error"] == nil {
				d["error"] = fmt.Sprintf("%.500s", sealError(res))
			}
		}
	}
	d["sealed"], d["empty"], d["failed"] = sealed, empty, failed
	return d
}

func sealError(res segments.SealResult) string {
	if res.Err == nil {
		return "not sealed"
	}
	return res.Err.Error()
}

func (s *Server) handleSealSegments(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	audit.Annotate(r.Context(), "segment.seal", audit.Target{Type: "segment"}, nil)
	if s.sealer == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "segment manager not configured", nil)
		return
	}
	results, err := s.sealer.SealNow(r.Context(), s.auditSeal(r.Context()))
	var spent *segments.SealBudgetError
	switch {
	case errors.As(err, &spent):
		// Rounded up, so a client that waits this long is let in.
		secs := int64((spent.RetryAfter + time.Second - 1) / time.Second)
		w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
		writeError(w, http.StatusTooManyRequests, "seal_busy",
			fmt.Sprintf("%s; try again in %d seconds", err, secs), nil)
		return
	case errors.Is(err, segments.ErrTooManySealCalls):
		w.Header().Set("Retry-After", sealBusyRetryAfter)
		writeError(w, http.StatusTooManyRequests, "seal_busy", err.Error()+"; try again once they finish", nil)
		return
	case errors.Is(err, segments.ErrManagerClosing):
		writeError(w, http.StatusServiceUnavailable, "shutting_down", "Logpond is shutting down; run the seal again once it has started", nil)
		return
	case err != nil && r.Context().Err() != nil:
		writeError(w, 499, "client_closed", "client cancelled request; the seals it started still run", nil)
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}

	out := sealResponse{Segments: make([]sealResultView, 0, len(results))}
	var sealed, empty, failed int
	var firstErr string
	for _, res := range results {
		v := sealResultView{ID: res.ID, Status: string(res.Status)}
		switch res.Status {
		case segments.SealStatusSealed:
			seg := viewSegment(res.Segment)
			v.Segment = &seg
			sealed++
		case segments.SealStatusEmpty:
			empty++
		default:
			msg := sealError(res)
			v.Error = &msg
			if failed == 0 {
				firstErr = msg
			}
			failed++
		}
		out.Segments = append(out.Segments, v)
	}
	// Kept only when the request waited for no seal: it found nothing
	// open, or only leftovers it does not seal.
	audit.Annotate(r.Context(), "", audit.Target{}, sealDetails(results))

	switch {
	case len(results) == 0:
		out.Message = "no open segment to seal"
	case failed > 0:
		msg := firstErr
		if failed > 1 {
			msg = fmt.Sprintf("%d of %d segments were not sealed; first: %s", failed, len(results), msg)
		}
		writeError(w, http.StatusInternalServerError, "seal_failed", msg, map[string]any{"segments": out.Segments})
		return
	default:
		out.Message = fmt.Sprintf("sealed %d segment(s)", sealed)
		if empty > 0 {
			out.Message += fmt.Sprintf("; %d held no events and were removed", empty)
		}
	}
	writeJSON(w, http.StatusOK, out)
}
