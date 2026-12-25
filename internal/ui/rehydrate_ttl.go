package ui

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/pathparam"
	"github.com/dokku/logpond/internal/rehydration"
)

// #156: the rehydrate dialog's data, and Extend from the Admin Segments
// tab.

func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Patch("/ui/admin/rehydrated/{id}", s.handleAdminRehydratedPatch)
	})
}

// rehydrateDialogView is the data of the rehydrate dialog: the choices
// with the configured default marked, and where downloads come from.
type rehydrateDialogView struct {
	Presets     []rehydration.Preset
	DefaultDays int
	MaxDays     int
	Backend     string
}

// rehydrateDialog is the dialog's data for an admin on the Search or
// Admin view, nil otherwise (viewers never get the dialog).
func (s *Server) rehydrateDialog(view string, isAdmin bool) *rehydrateDialogView {
	if !isAdmin || (view != "search" && view != "admin") {
		return nil
	}
	days := s.RehydrationTTLDays()
	backend := "the archive"
	info := s.ArchiveInfo()
	switch info.Kind {
	case "s3":
		if info.Detail != "" {
			backend = info.Detail
		}
	case "script":
		backend = "the archive script"
	}
	return &rehydrateDialogView{
		Presets:     rehydration.Presets(days),
		DefaultDays: days,
		MaxDays:     rehydration.MaxTTLDays,
		Backend:     backend,
	}
}

// handleAdminRehydratedPatch extends or pins a rehydrated segment's time
// limit from the Extend dialog and renders the fresh row. Form fields:
// extend=<days> or keep=persistent. The UI can't time-limit a pinned
// segment, so the API's set-from-now operation isn't offered here.
func (s *Server) handleAdminRehydratedPatch(w http.ResponseWriter, r *http.Request) {
	id := pathparam.Get(r, "id")
	audit.Annotate(r.Context(), "rehydrated.extend", audit.Target{Type: "segment", ID: id, Name: id}, nil)
	if s.catalog == nil {
		http.Error(w, "catalog not configured", http.StatusInternalServerError)
		return
	}
	extend := strings.TrimSpace(r.FormValue("extend"))
	keep := strings.TrimSpace(r.FormValue("keep"))
	var op rehydration.Op
	switch {
	case extend != "" && keep == "":
		n, err := strconv.Atoi(extend)
		if err != nil {
			http.Error(w, "extend must be a number of days", http.StatusBadRequest)
			return
		}
		op = rehydration.Op{Kind: rehydration.OpExtend, Days: n}
	case extend == "" && keep == "persistent":
		op = rehydration.Op{Kind: rehydration.OpPin}
	default:
		http.Error(w, "send extend=<days> or keep=persistent", http.StatusBadRequest)
		return
	}
	audit.Annotate(r.Context(), op.AuditAction(), audit.Target{}, op.AuditDetails())

	before, after, err := rehydration.Update(r.Context(), s.catalog, id, op, time.Now().UTC())
	if err != nil {
		var e *rehydration.Error
		if !errors.As(err, &e) {
			if errors.Is(err, sql.ErrNoRows) {
				http.Error(w, "segment not found", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		status := http.StatusInternalServerError
		switch e.Code {
		case rehydration.CodeBadRequest, rehydration.CodeInvalidTTLDays:
			status = http.StatusBadRequest
		case rehydration.CodeNotFound:
			status = http.StatusNotFound
		case rehydration.CodeNotRehydrated, rehydration.CodeSegmentPersistent, rehydration.CodeConcurrentUpdate:
			status = http.StatusConflict
		}
		http.Error(w, e.Message, status)
		return
	}
	audit.SetChange(r.Context(), rehydration.Change(before), rehydration.Change(after))
	s.renderHTML(w, "fragments/admin_segment_row.html", toSegmentRow(after), http.StatusOK)
}
