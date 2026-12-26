package ui

import (
	"errors"
	"net/http"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

const uiCountLimitGuard = 10001

func (s *Server) handleCount(w http.ResponseWriter, r *http.Request) {
	if !s.parseQueryForm(w, r) {
		return
	}
	in := readQueryForm(r)
	req, err := s.buildQueryRequest(in, 1)
	if err != nil {
		// Empty count slot when the input is incomplete: avoid showing
		// "error" while the user is mid-typing.
		s.renderHTML(w, "fragments/count_indicator.html", countView{}, http.StatusOK)
		return
	}
	ctx, skipped := query.WithUnavailable(r.Context())
	count, exact, _, durationMs, err := s.executor.Count(ctx, req, uiCountLimitGuard)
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
		// The results show the error; the count only stays empty.
		if !query.Expected(err) {
			s.logger.Error("ui count failed", "err", err)
		}
		s.renderHTML(w, "fragments/count_indicator.html", countView{}, http.StatusOK)
		return
	}
	out := countView{Count: count, DurationMs: durationMs, Skipped: len(skipped.IDs()) > 0 || len(skipped.TooLarge()) > 0}
	if !exact {
		out.Count = uiCountLimitGuard - 1
		out.LowerBound = true
	}
	s.renderHTML(w, "fragments/count_indicator.html", out, http.StatusOK)
}
