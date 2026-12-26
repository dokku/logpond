package ui

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/pathparam"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/retention"
	"github.com/dokku/logpond/internal/segmentlock"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/uploadbody"
)

// buildArchiveView shapes the archive pane for either the S3 or script
// variants. Live capability state comes from the backend's probe cache.
func (s *Server) buildArchiveView() archiveView {
	info := s.ArchiveInfo()
	v := archiveView{
		Kind:   info.Kind,
		Detail: info.Detail,
	}
	switch info.Kind {
	case "s3":
		v.S3 = &archiveS3View{
			Endpoint: info.Endpoint,
			Bucket:   info.Bucket,
			Prefix:   info.Prefix,
		}
	case "script":
		v.Script = &archiveScriptView{
			Path:    info.Path,
			Timeout: info.Timeout,
		}
	}
	if backend := archive.Resolve(s.archiveBackend); backend != nil {
		d := backend.CapabilityDetail()
		v.Capabilities = archiveCapsView{
			Archive:  d.Archive,
			Retrieve: d.Retrieve,
			Verify:   d.Verify,
		}
	} else {
		v.Capabilities = archiveCapsView{Archive: "no", Retrieve: "no", Verify: "no"}
	}
	cached := s.snapshotAdmin()
	v.LastVerify = cached.lastVerify
	v.LastTest = cached.lastTest
	return v
}

// buildFacetTable mirrors the facets registry into the table rows the
// admin pane renders, with editability flags so the template doesn't
// have to re-read the facets package's constants.
func (s *Server) buildFacetTable() facetTableView {
	t := facetTableView{}
	if s.facets == nil {
		return t
	}
	for _, d := range s.facets.List() {
		row := facetRowView{
			Name:           d.Name,
			Field:          d.Field,
			DisplayLabel:   d.DisplayLabel,
			CardinalityCap: d.CardinalityCap,
			ValueType:      d.ValueType,
			Kind:           string(d.Kind),
			Source:         string(d.Source),
		}
		switch {
		case d.Kind == facets.KindBuiltin:
			row.CapEditable = true
			row.UICap = d.UICap
			row.ConfigCap = d.ConfigCap
			row.Conflict = d.Conflict()
			if d.ConfigCap > 0 {
				row.Placeholder = fmt.Sprintf("config %d", d.ConfigCap)
			} else {
				row.Placeholder = fmt.Sprintf("default %d", d.DefaultCap)
			}
		case d.Source == facets.SourceUI:
			row.Editable = true
		case d.HiddenUI != nil:
			row.HiddenUI = true
			row.HiddenField = d.HiddenUI.Field
			row.HiddenCap = d.HiddenUI.CardinalityCap
		}
		t.Items = append(t.Items, row)
	}
	return t
}

// computeStorage sums catalog rows into per-state buckets. The active
// segment's size isn't tracked in the catalog yet (it's the DuckDB
// file's growing on-disk size), so we leave its Count at the number of
// active rows and SizeBytes at zero with a "—" display.
func (s *Server) computeStorage(r *http.Request) storageView {
	v := storageView{MaxSize: s.retentionNow().Field(retention.FieldMaxSize).Value, UpdatedAt: nowUTC().Format("15:04:05Z")}
	if s.catalog == nil {
		return v
	}
	segs, err := s.catalog.ListSegments(r.Context())
	if err != nil {
		s.logger.Warn("admin: list segments for storage", "err", err)
		return v
	}
	for _, seg := range segs {
		switch seg.State {
		case catalog.StateActive:
			v.Active.Count++
		case catalog.StateSealed:
			v.Sealed.Count++
			v.Sealed.SizeBytes += seg.SizeBytes
		case catalog.StateRehydrated:
			v.Rehydrated.Count++
			v.Rehydrated.SizeBytes += seg.SizeBytes
		case catalog.StateArchived:
			v.Archived.Count++
			if seg.LocalPath.Valid && seg.LocalPath.String != "" {
				v.Archived.SizeBytes += seg.SizeBytes
			}
		}
	}
	v.Sealed.SizeDisplay = humanBytes(v.Sealed.SizeBytes)
	v.Rehydrated.SizeDisplay = humanBytes(v.Rehydrated.SizeBytes)
	v.Archived.SizeDisplay = humanBytes(v.Archived.SizeBytes)
	v.TotalLocal.Count = v.Sealed.Count + v.Rehydrated.Count + v.Active.Count
	v.TotalLocal.SizeBytes = v.Sealed.SizeBytes + v.Rehydrated.SizeBytes + v.Archived.SizeBytes
	v.TotalLocal.SizeDisplay = humanBytes(v.TotalLocal.SizeBytes)
	v.Active.SizeDisplay = ""
	return v
}

// buildSegmentsTable returns rows scoped to the optional state filter,
// applying a deterministic newest-first order so paging is stable.
func (s *Server) buildSegmentsTable(r *http.Request, state string, offset, limit int) segmentsTableView {
	t := segmentsTableView{
		State:  state,
		Offset: offset,
		Limit:  limit,
		States: []string{"", catalog.StateActive, catalog.StateSealed, catalog.StateArchived, catalog.StateRehydrated, catalog.StateLost},
	}
	if s.catalog == nil {
		return t
	}
	segs, err := s.catalog.ListSegments(r.Context())
	if err != nil {
		s.logger.Warn("admin: list segments", "err", err)
		return t
	}
	if state != "" {
		filtered := segs[:0]
		for _, seg := range segs {
			if seg.State == state {
				filtered = append(filtered, seg)
			}
		}
		segs = filtered
	}
	t.Total = len(segs)
	if offset > len(segs) {
		offset = len(segs)
	}
	end := offset + limit
	if end > len(segs) {
		end = len(segs)
	}
	page := segs[offset:end]
	for _, seg := range page {
		t.Items = append(t.Items, toSegmentRow(seg))
	}
	t.HasPrev = offset > 0
	t.HasNext = end < len(segs)
	if t.HasPrev {
		prev := offset - limit
		if prev < 0 {
			prev = 0
		}
		t.PrevURL = fmt.Sprintf("/ui/admin/segments?state=%s&offset=%d&limit=%d", url.QueryEscape(state), prev, limit)
	}
	if t.HasNext {
		t.NextURL = fmt.Sprintf("/ui/admin/segments?state=%s&offset=%d&limit=%d", url.QueryEscape(state), end, limit)
	}
	return t
}

func toSegmentRow(seg catalog.Segment) segmentRowView {
	return toSegmentRowAt(seg, time.Now().UTC())
}

// segmentLimit shapes a rehydrated segment's time limit caption (#156).
func segmentLimit(seg catalog.Segment, now time.Time) *segmentLimitView {
	if seg.State != catalog.StateRehydrated || !seg.LocalPath.Valid {
		return nil
	}
	if !seg.EvictAfter.Valid {
		return &segmentLimitView{Persistent: true}
	}
	t := seg.EvictAfter.Time.UTC()
	layout := "Jan 2, 15:04"
	if t.Year() != now.UTC().Year() {
		layout = "Jan 2, 2006, 15:04"
	}
	return &segmentLimitView{
		Expired: !t.After(now),
		ISO:     t.Format(time.RFC3339),
		Label:   t.Format(layout),
		Title:   t.Format("2006-01-02 15:04:05") + " UTC",
	}
}

func toSegmentRowAt(seg catalog.Segment, now time.Time) segmentRowView {
	row := segmentRowView{
		ID:         seg.ID,
		State:      seg.State,
		StateLabel: seg.State,
		// The window, not the events' earliest and latest times (#231).
		TimeStart:   seg.WindowStart.UTC().Format("15:04"),
		TimeEnd:     seg.WindowEnd.UTC().Format("15:04"),
		Rows:        seg.RowCount,
		RowsDisplay: humanCount(seg.RowCount),
		SizeBytes:   seg.SizeBytes,
		SizeDisplay: humanBytes(seg.SizeBytes),
	}
	row.TimeRange = fmt.Sprintf("%s–%s", row.TimeStart, row.TimeEnd)
	row.Limit = segmentLimit(seg, now)
	if names := decodeSourceList(seg.SourceNames); len(names) > 0 {
		row.Sources = names
	}
	switch seg.State {
	case catalog.StateActive:
		row.IsCurrent = true
		row.Action = segmentActionView{Kind: "none", Tooltip: "current segment"}
	case catalog.StateSealed:
		if seg.LocalPath.Valid {
			row.Action = segmentActionView{Kind: "archive"}
		} else {
			row.Action = segmentActionView{Kind: "none", Tooltip: "no local file"}
		}
	case catalog.StateArchived:
		if seg.LocalPath.Valid {
			row.Action = segmentActionView{Kind: "none", Tooltip: "archived; local copy retained"}
		} else {
			row.Action = segmentActionView{Kind: "rehydrate"}
		}
	case catalog.StateRehydrated:
		row.Action = segmentActionView{Kind: "evict"}
	case catalog.StateLost:
		row.Action = segmentActionView{Kind: "none", Tooltip: "file lost"}
	default:
		row.Action = segmentActionView{Kind: "none"}
	}
	if (seg.ID == "." || seg.ID == "..") && row.Action.Kind != "none" {
		// A browser resolves these in a URL even when they are escaped, so
		// the button would send its request to another route (#410).
		row.Action = segmentActionView{Kind: "none", Tooltip: "this ID cannot be used in a link; use the API"}
	}
	return row
}

func decodeSourceList(ns sql.NullString) []string {
	if !ns.Valid || ns.String == "" {
		return nil
	}
	var out []string
	if err := json.Unmarshal([]byte(ns.String), &out); err == nil {
		return out
	}
	return nil
}

// handleAdminRetentionRun runs (or dry-runs) the retention policy and
// renders the result fragment back into the admin pane.
func (s *Server) handleAdminRetentionRun(w http.ResponseWriter, r *http.Request) {
	if s.retention == nil {
		s.renderRetentionResult(w, &retentionResultView{Error: "retention evaluator not configured"})
		return
	}
	dryRun := r.URL.Query().Get("dry_run") == "true"
	res, err := s.retention.Run(r.Context(), dryRun)
	view := &retentionResultView{DryRun: dryRun, Evaluated: res.Evaluated}
	if err != nil {
		view.Error = s.internalError("retention run failed", err)
		s.saveRetentionResult(view)
		s.renderRetentionResult(w, view)
		return
	}
	for _, a := range res.Actions {
		view.Actions = append(view.Actions, retentionActionView{
			SegmentID: a.SegmentID,
			Action:    a.Action,
			Reason:    a.Reason,
			Executed:  a.Executed,
			Error:     a.Error,
			Skipped:   a.Skipped,
		})
	}
	s.saveRetentionResult(view)
	s.renderRetentionResult(w, view)
}

func (s *Server) renderRetentionResult(w http.ResponseWriter, v *retentionResultView) {
	s.renderHTML(w, "fragments/admin_retention_result.html", v, http.StatusOK)
}

// handleAdminArchiveVerify invokes the backend's verify operation and
// renders the matching fragment.
func (s *Server) handleAdminArchiveVerify(w http.ResponseWriter, r *http.Request) {
	view := &verifyResultView{}
	// One backend for the capability check and the verify (#207).
	backend := archive.Resolve(s.archiveBackend)
	if backend == nil {
		view.Error = "archive backend not configured"
		s.saveVerifyResult(view)
		s.renderHTML(w, "fragments/admin_verify_result.html", view, http.StatusOK)
		return
	}
	caps := backend.Capabilities()
	if !caps.Verify {
		view.Error = "backend does not support verify"
		s.saveVerifyResult(view)
		s.renderHTML(w, "fragments/admin_verify_result.html", view, http.StatusOK)
		return
	}
	res, err := backend.Verify(r.Context(), nil)
	if err != nil {
		view.Error = err.Error()
		s.saveVerifyResult(view)
		s.renderHTML(w, "fragments/admin_verify_result.html", view, http.StatusOK)
		return
	}
	view.Backend = res.Backend
	view.Scanned = res.Scanned
	view.Verified = res.Verified
	view.Orphaned = res.OrphanedParquets
	view.Dangling = res.DanglingManifests
	view.Missing = res.MissingParquets
	for _, f := range res.Failed {
		view.Failed = append(view.Failed, verifyFailedView{
			SegmentID: f.SegmentID, ExitCode: f.ExitCode, Note: f.Note,
		})
	}
	s.saveVerifyResult(view)
	s.renderHTML(w, "fragments/admin_verify_result.html", view, http.StatusOK)
}

// handleAdminArchiveTest re-runs the script backend's --probe and
// surfaces the updated capability state. See IMPLEMENTATION-NOTES Phase
// 13 for why we deferred the synthetic-segment variant.
func (s *Server) handleAdminArchiveTest(w http.ResponseWriter, r *http.Request) {
	view := &testInvocationView{}
	// Probe and report the same backend (#207).
	backend := archive.Resolve(s.archiveBackend)
	if backend == nil {
		view.Error = "archive backend not configured"
		s.saveTestResult(view)
		s.renderHTML(w, "fragments/admin_test_result.html", view, http.StatusOK)
		return
	}
	probe, ok := backend.(interface {
		Probe(ctx context.Context) error
	})
	if !ok {
		view.Error = "active backend does not support probe (use S3 verify)"
		s.saveTestResult(view)
		s.renderHTML(w, "fragments/admin_test_result.html", view, http.StatusOK)
		return
	}
	if err := probe.Probe(r.Context()); err != nil {
		view.Error = err.Error()
	}
	d := backend.CapabilityDetail()
	view.Capabilities = archiveCapsView{
		Archive: d.Archive, Retrieve: d.Retrieve, Verify: d.Verify,
	}
	s.saveTestResult(view)
	s.renderHTML(w, "fragments/admin_test_result.html", view, http.StatusOK)
}

func (s *Server) handleAdminFacetsTable(w http.ResponseWriter, r *http.Request) {
	s.renderHTML(w, "fragments/admin_facet_table.html", s.buildFacetTable(), http.StatusOK)
}

func (s *Server) handleAdminFacetCreate(w http.ResponseWriter, r *http.Request) {
	if s.facets == nil {
		http.Error(w, "facets registry not configured", http.StatusServiceUnavailable)
		return
	}
	// Named before the form is parsed so a bad form is still recorded
	// as facet.create; the target follows once the name is known.
	audit.Annotate(r.Context(), "facet.create", audit.Target{}, nil)
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	in := facets.CreateInput{
		Name:         strings.TrimSpace(r.FormValue("name")),
		Field:        strings.TrimSpace(r.FormValue("field")),
		DisplayLabel: strings.TrimSpace(r.FormValue("display_label")),
		ValueType:    strings.TrimSpace(r.FormValue("value_type")),
	}
	audit.Annotate(r.Context(), "facet.create", audit.Target{Type: "facet", ID: in.Name, Name: in.Name}, nil)
	// An empty cap means the default.
	if v := strings.TrimSpace(r.FormValue("cardinality_cap")); v != "" {
		n, ok := parseCustomCap(v)
		if !ok {
			http.Error(w, customCapMessage, http.StatusBadRequest)
			return
		}
		in.CardinalityCap = n
	}
	def, err := s.facets.CreateUI(r.Context(), in)
	if err != nil {
		s.renderFacetError(w, err, in.Name, true, false)
		return
	}
	audit.SetChange(r.Context(), nil, facets.AuditChange(def))
	s.renderHTML(w, "fragments/admin_facet_table.html", s.buildFacetTable(), http.StatusOK)
}

// facetCapMessage is the Facets tab's answer to a built-in cap it can't
// take (#155).
var facetCapMessage = fmt.Sprintf("Cap must be a whole number from 1 to %d, or empty to remove it.", facets.MaxBuiltinCap)

// customCapMessage is the answer to a custom facet cap the tab can't
// take (#185). Empty isn't in it: on a row it changes nothing, and on
// create it means the default.
var customCapMessage = fmt.Sprintf("Cap must be a whole number from 1 to %d.", facets.MaxBuiltinCap)

// parseCustomCap reads a custom facet cap typed on the tab: 1-1000. The
// API's 0 (the default) isn't offered here, as the input says min 1.
func parseCustomCap(v string) (int, bool) {
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > facets.MaxBuiltinCap {
		return 0, false
	}
	return n, true
}

func (s *Server) handleAdminFacetPatch(w http.ResponseWriter, r *http.Request) {
	if s.facets == nil {
		http.Error(w, "facets registry not configured", http.StatusServiceUnavailable)
		return
	}
	name := pathparam.Get(r, "name")
	audit.Annotate(r.Context(), "facet.update", audit.Target{Type: "facet", ID: name, Name: name}, nil)
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if d, ok := s.facets.Get(name); ok && d.Kind == facets.KindBuiltin {
		s.patchBuiltinFacetCap(w, r, name)
		return
	}
	before, _ := s.facets.Get(name)
	patch := facets.PatchInput{}
	if v := strings.TrimSpace(r.FormValue("display_label")); v != "" {
		patch.DisplayLabel = &v
	}
	// An empty cap leaves it as it is.
	if v := strings.TrimSpace(r.FormValue("cardinality_cap")); v != "" {
		n, ok := parseCustomCap(v)
		if !ok {
			http.Error(w, customCapMessage, http.StatusBadRequest)
			return
		}
		patch.CardinalityCap = &n
	}
	after, err := s.facets.UpdateUI(r.Context(), name, patch)
	if err != nil {
		s.renderFacetError(w, err, name, false, false)
		return
	}
	if b, a, changed := facets.AuditChanges(before, after); changed {
		audit.SetChange(r.Context(), b, a)
	}
	s.renderHTML(w, "fragments/admin_facet_table.html", s.buildFacetTable(), http.StatusOK)
}

// patchBuiltinFacetCap sets or clears a built-in facet's UI cap from the
// Facets tab (#155): an empty cap removes it, 1-1000 sets it. The label
// is fixed, so the form doesn't send one.
func (s *Server) patchBuiltinFacetCap(w http.ResponseWriter, r *http.Request, name string) {
	cap := 0
	if v := strings.TrimSpace(r.FormValue("cardinality_cap")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > facets.MaxBuiltinCap {
			http.Error(w, facetCapMessage, http.StatusBadRequest)
			return
		}
		cap = n
	}
	before, after, err := s.facets.UpdateBuiltinCap(r.Context(), name, cap)
	if err != nil {
		s.renderFacetError(w, err, name, false, true)
		return
	}
	if b, a, changed := facets.AuditChanges(before, after); changed {
		audit.SetChange(r.Context(), b, a)
	}
	s.renderHTML(w, "fragments/admin_facet_table.html", s.buildFacetTable(), http.StatusOK)
}

func (s *Server) handleAdminFacetDelete(w http.ResponseWriter, r *http.Request) {
	if s.facets == nil {
		http.Error(w, "facets registry not configured", http.StatusServiceUnavailable)
		return
	}
	name := pathparam.Get(r, "name")
	audit.Annotate(r.Context(), "facet.delete", audit.Target{Type: "facet", ID: name, Name: name}, nil)
	// DeleteUI returns what it deleted: a UI facet, or the UI facet a
	// config facet hid (#185), not the config facet.
	deleted, err := s.facets.DeleteUI(r.Context(), name)
	if err != nil {
		s.renderFacetError(w, err, name, false, false)
		return
	}
	audit.SetChange(r.Context(), facets.AuditChange(deleted), nil)
	s.renderHTML(w, "fragments/admin_facet_table.html", s.buildFacetTable(), http.StatusOK)
}

// renderFacetError answers a failed facet write with a plain sentence,
// which the Facets table row shows in its error line (#155). create says
// whether the write was a create, where a conflict is a taken name rather
// than a facet that can't be changed here; builtin picks the built-in
// cap message over the custom one (#185).
func (s *Server) renderFacetError(w http.ResponseWriter, err error, name string, create, builtin bool) {
	var fe *facets.FieldError
	switch {
	case errors.As(err, &fe):
		status := http.StatusBadRequest
		if errors.Is(err, facets.ErrConflict) {
			status = http.StatusConflict
		}
		msg := upperFirst(fe.Message) + "."
		if fe.Field == "cardinality_cap" {
			msg = customCapMessage
			if builtin {
				msg = facetCapMessage
			}
		}
		http.Error(w, msg, status)
	case errors.Is(err, facets.ErrConflict) && create:
		http.Error(w, fmt.Sprintf("Facet %q already exists.", name), http.StatusConflict)
	case errors.Is(err, facets.ErrConflict):
		http.Error(w, fmt.Sprintf("Facet %q can't be changed or removed here: only facets added on this tab can.", name), http.StatusConflict)
	case errors.Is(err, facets.ErrNotFound):
		http.Error(w, fmt.Sprintf("Facet %q no longer exists. Reload the page.", name), http.StatusNotFound)
	case errors.Is(err, facets.ErrInvalid):
		msg := strings.TrimPrefix(err.Error(), facets.ErrInvalid.Error()+": ")
		http.Error(w, upperFirst(msg)+".", http.StatusBadRequest)
	default:
		s.logger.Error("admin facet write failed", "facet", name, "err", err)
		http.Error(w, "Couldn't save the facet. Try again.", http.StatusInternalServerError)
	}
}

// upperFirst capitalizes the first letter of an error message.
func upperFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

func (s *Server) handleAdminStorage(w http.ResponseWriter, r *http.Request) {
	s.renderHTML(w, "fragments/admin_storage.html", s.computeStorage(r), http.StatusOK)
}

func (s *Server) handleAdminSegments(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	offset := parseQueryInt(r, "offset", 0)
	limit := parseQueryInt(r, "limit", defaultSegmentsLimit)
	t := s.buildSegmentsTable(r, state, offset, limit)
	s.renderHTML(w, "fragments/admin_segments.html", t, http.StatusOK)
}

// handleAdminSegmentArchive kicks off an archive job for a single
// segment, replacing the action cell with a polling indicator.
func (s *Server) handleAdminSegmentArchive(w http.ResponseWriter, r *http.Request) {
	id := pathparam.Get(r, "id")
	audit.Annotate(r.Context(), "archive.run", audit.Target{Type: "segment", ID: id, Name: id}, nil)
	// The job keeps the backend resolved here across a reload (#207).
	backend := archive.Resolve(s.archiveBackend)
	if backend == nil || !backend.Capabilities().Archive {
		http.Error(w, "archive backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if s.jobs == nil || s.catalog == nil {
		http.Error(w, "jobs manager not configured", http.StatusInternalServerError)
		return
	}
	seg, err := s.catalog.GetSegment(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "segment not found", http.StatusNotFound)
			return
		}
		s.writeInternalError(w, "loading segment", err)
		return
	}
	if seg.State != catalog.StateSealed || !seg.LocalPath.Valid {
		http.Error(w, "segment not eligible for archive", http.StatusConflict)
		return
	}
	jobID, err := s.jobs.Run(r.Context(), jobs.CreatePayload{
		Type: jobs.TypeArchive, Payload: map[string]any{"segments": []string{id}}, TotalItems: 1,
	}, func(ctx context.Context, jid string) error {
		return s.runSegmentArchive(ctx, backend, jid, seg)
	})
	if err != nil {
		s.writeInternalError(w, "starting archive job", err)
		return
	}
	s.renderHTML(w, "fragments/admin_job_row.html", jobRowView{
		SegmentID: id, JobID: jobID, State: "running", Progress: "archiving",
	}, http.StatusOK)
}

func (s *Server) handleAdminSegmentRehydrate(w http.ResponseWriter, r *http.Request) {
	id := pathparam.Get(r, "id")
	audit.Annotate(r.Context(), "rehydrate.start", audit.Target{Type: "segment", ID: id, Name: id}, nil)
	// The job keeps the backend resolved here across a reload (#207).
	backend := archive.Resolve(s.archiveBackend)
	if backend == nil || !backend.Capabilities().Retrieve {
		http.Error(w, "retrieve unsupported", http.StatusServiceUnavailable)
		return
	}
	if s.jobs == nil || s.catalog == nil {
		http.Error(w, "jobs manager not configured", http.StatusInternalServerError)
		return
	}
	seg, err := s.catalog.GetSegment(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "segment not found", http.StatusNotFound)
			return
		}
		s.writeInternalError(w, "loading segment", err)
		return
	}
	if !(seg.S3URL.Valid || seg.ArchiveRef.Valid) {
		http.Error(w, "segment has no archive copy", http.StatusConflict)
		return
	}
	// #156: only an archived segment with no local file is rehydrated
	// here; a rehydrated one is changed with Extend, so a stale page
	// can't shorten or un-pin it.
	if seg.State != catalog.StateArchived || seg.LocalPath.Valid {
		http.Error(w, "segment is already rehydrated; use Extend", http.StatusConflict)
		return
	}
	keep, err := rehydration.ParseKeepForm(r.FormValue("keep"), s.RehydrationTTLDays())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	audit.Annotate(r.Context(), "", audit.Target{}, keep.Details())
	// #144: refused when the download would take free space below the
	// reserve plus the next seal's need.
	ticket, err := s.disk.Admit(seg.SizeBytes, "rehydrate")
	if err != nil {
		http.Error(w, err.Error(), http.StatusTooManyRequests)
		return
	}
	jobID, err := s.jobs.Run(r.Context(), jobs.CreatePayload{
		Type:       jobs.TypeRehydrate,
		Payload:    map[string]any{"segments": []string{id}, "ttl_days": keep.Days, "persistent": keep.Persistent},
		TotalItems: 1, TotalBytes: seg.SizeBytes,
	}, func(ctx context.Context, jid string) error {
		ctx, done := ticket.Bind(ctx)
		defer done()
		return diskspace.Cause(ctx, s.runSegmentRehydrate(ctx, backend, jid, seg, keep))
	})
	if err != nil {
		ticket.Release()
		s.writeInternalError(w, "starting rehydrate job", err)
		return
	}
	s.renderHTML(w, "fragments/admin_job_row.html", jobRowView{
		SegmentID: id, JobID: jobID, State: "running", Progress: "rehydrating",
	}, http.StatusOK)
}

func (s *Server) handleAdminRehydratedDelete(w http.ResponseWriter, r *http.Request) {
	id := pathparam.Get(r, "id")
	audit.Annotate(r.Context(), "rehydrated.delete", audit.Target{Type: "segment", ID: id, Name: id}, nil)
	if s.catalog == nil {
		http.Error(w, "catalog not configured", http.StatusInternalServerError)
		return
	}
	seg, err := s.catalog.GetSegment(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "segment not found", http.StatusNotFound)
			return
		}
		s.writeInternalError(w, "loading segment", err)
		return
	}
	if seg.State != catalog.StateRehydrated {
		http.Error(w, "segment is not rehydrated", http.StatusConflict)
		return
	}
	if code, msg := s.evictRehydrated(r.Context(), id); code != 0 {
		http.Error(w, msg, code)
		return
	}
	// Re-fetch and render the row in its new state.
	fresh, err := s.catalog.GetSegment(r.Context(), id)
	if err != nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.renderHTML(w, "fragments/admin_segment_row.html", toSegmentRow(fresh), http.StatusOK)
}

// evictRehydrated removes rehydrated segment id's local copy. It
// returns 0, or the status and message of a refusal. The removal hold
// and the segment lock are given back before the caller renders, so
// queries of the segment do not wait on the response (#230).
func (s *Server) evictRehydrated(ctx context.Context, id string) (int, string) {
	// The query check and the removal are one step (#230).
	if s.executor != nil {
		release, ok := s.executor.HoldForRemoval(id)
		if !ok {
			return http.StatusConflict, "segment busy"
		}
		defer release()
	}
	// A rehydrate job or the evictor holds the segment.
	unlock, ok := segmentlock.TryLock(id)
	if !ok {
		return http.StatusConflict, "segment is busy"
	}
	defer unlock()
	// Re-read under the lock: the evictor or a rehydrate may have
	// changed the row since the first read.
	seg, err := s.catalog.GetSegment(ctx, id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return http.StatusInternalServerError, s.internalError("loading segment", err)
	}
	if err != nil || seg.State != catalog.StateRehydrated {
		return http.StatusConflict, "segment is not rehydrated"
	}
	if err := rehydration.Evict(ctx, s.catalog, seg); err != nil {
		return http.StatusInternalServerError, s.internalError("evicting rehydrated segment", err)
	}
	return 0, ""
}

// handleAdminJob renders a small fragment with the current progress of
// a job, suitable for HTMX polling at 2s intervals.
func (s *Server) handleAdminJob(w http.ResponseWriter, r *http.Request) {
	id := pathparam.Get(r, "id")
	segID := r.URL.Query().Get("segment_id")
	if s.jobs == nil {
		http.Error(w, "jobs unavailable", http.StatusServiceUnavailable)
		return
	}
	view, err := s.jobs.Get(r.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	if err != nil {
		s.writeInternalError(w, "loading job", err)
		return
	}
	row := jobRowView{
		SegmentID: segID,
		JobID:     id,
		State:     view.State,
		Done:      view.State == "completed",
		Failed:    view.State == "failed",
	}
	if view.Progress.Total > 0 {
		row.Progress = fmt.Sprintf("%d / %d", view.Progress.Completed, view.Progress.Total)
	} else {
		row.Progress = "running"
	}
	if view.Error != nil {
		if m, ok := view.Error.(map[string]any); ok {
			if msg, ok := m["message"].(string); ok {
				row.Error = msg
			}
		}
		if row.Error == "" {
			row.Error = fmt.Sprintf("%v", view.Error)
		}
	}
	// On completion, swap back to the refreshed segment row so the
	// table reflects the new state without a full page reload.
	if row.Done && segID != "" && s.catalog != nil {
		if seg, err := s.catalog.GetSegment(r.Context(), segID); err == nil {
			// The poll targets the action cell; a whole row swapped in
			// there would nest a <tr> with a duplicate id (#156), so
			// retarget the row itself. Its id is not used: one that an
			// older version imported need not be a valid selector (#410).
			w.Header().Set("HX-Retarget", "closest tr")
			w.Header().Set("HX-Reswap", "outerHTML")
			s.renderHTML(w, "fragments/admin_segment_row.html", toSegmentRow(seg), http.StatusOK)
			return
		}
	}
	s.renderHTML(w, "fragments/admin_job_row.html", row, http.StatusOK)
}

func (s *Server) handleAdminImport(w http.ResponseWriter, r *http.Request) {
	view := importResultView{}
	if s.catalog == nil || s.dataDir == "" {
		view.Error = "import not configured"
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	// #287: over the cap, refused before anything is read or admitted.
	if r.ContentLength > uploadbody.MaxImportBody {
		view.Error = uploadbody.TooLargeText
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	// #287: whatever the answer, the rest of the upload is read and
	// discarded before it is sent, so the browser, which sends the
	// whole body before it reads the answer, sees it instead of a reset.
	body := uploadbody.Track(r)
	defer body.Drain(w, uploadbody.Options{Max: uploadbody.MaxImportBody})
	// #144: refused at the reserve, or when the upload would take free
	// space below it plus the next seal's need, before the body is read;
	// the body stops if the disk fills while it is read.
	upload, err := s.disk.AdmitUpload(r)
	if err != nil {
		view.Error = err.Error()
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	defer upload.Done()
	r.Body = http.MaxBytesReader(w, r.Body, uploadbody.MaxImportBody)
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		if r.MultipartForm != nil {
			_ = r.MultipartForm.RemoveAll()
		}
		view.Error = err.Error()
		if upload.IsDiskFull(err) {
			view.Error = s.diskFullText("import")
		}
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	// #287: the form's Persistent checkbox is a form field; FormValue
	// sees it as well as a persistent query parameter.
	persistent := r.FormValue("persistent") == "true"
	rehydratedDir := filepath.Join(s.dataDir, "rehydrated")
	if err := os.MkdirAll(rehydratedDir, 0o755); err != nil {
		view.Error = s.internalError("import: making rehydrated/", err)
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	stage, err := os.MkdirTemp(rehydratedDir, ".import-")
	if err != nil {
		view.Error = s.internalError("import: making the staging folder", err)
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	defer os.RemoveAll(stage)

	parquetTmp := filepath.Join(stage, "parquet")
	manifestTmp := filepath.Join(stage, "manifest.json")
	if err := saveFormFile(r, "parquet", parquetTmp, s.disk.Writer); err != nil {
		view.Error = "parquet: " + err.Error()
		if upload.IsDiskFull(err) {
			view.Error = s.diskFullText("import")
		}
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	if err := segments.VerifyParquetMagic(parquetTmp); err != nil {
		view.Error = "parquet: " + err.Error()
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	if err := saveFormFile(r, "manifest", manifestTmp, s.disk.Writer); err != nil {
		view.Error = "manifest: " + err.Error()
		if upload.IsDiskFull(err) {
			view.Error = s.diskFullText("import")
		}
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	manifest, err := segments.ReadImportManifest(manifestTmp, s.segmentWindow)
	if err != nil {
		view.Error = "manifest invalid: " + err.Error()
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	sha, size, err := segments.ParquetSHA256(parquetTmp)
	if err != nil {
		view.Error = s.internalError("import: reading the Parquet", err)
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	if !strings.EqualFold(sha, manifest.ParquetSHA256) {
		view.Error = fmt.Sprintf("parquet sha mismatch: got %s want %s", sha, manifest.ParquetSHA256)
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	if err := query.CheckImport(r.Context(), manifest, parquetTmp); err != nil {
		view.Error = "manifest invalid: " + err.Error()
		if unchecked := (*query.CheckError)(nil); errors.As(err, &unchecked) {
			view.Error = unchecked.Error()
			s.logger.Warn("import: the Parquet could not be checked", "segment_id", manifest.SegmentID, "err", unchecked.Cause)
		}
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	if _, err := s.catalog.GetSegment(r.Context(), manifest.SegmentID); err == nil {
		view.Error = "segment already exists: " + manifest.SegmentID
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	} else if !errors.Is(err, sql.ErrNoRows) {
		view.Error = s.internalError("import: loading segment", err)
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	overlapping, _ := s.catalog.SegmentsOverlapping(r.Context(), manifest.TimeStart, manifest.TimeEnd)
	for _, o := range overlapping {
		if o.ID == manifest.SegmentID {
			continue
		}
		view.Overlaps = append(view.Overlaps, importOverlapView{
			SegmentID: o.ID,
			TimeRange: o.TimeStart.UTC().Format("15:04") + "–" + o.TimeEnd.UTC().Format("15:04"),
		})
	}
	importPersistent := persistent || manifest.Persistent
	var evict *time.Time
	if !importPersistent {
		t := time.Now().UTC().Add(time.Duration(s.RehydrationTTLDays()) * rehydration.Day)
		evict = &t
	}
	sourcesJSON := ""
	if len(manifest.SourceNames) > 0 {
		if buf, err := json.Marshal(manifest.SourceNames); err == nil {
			sourcesJSON = string(buf)
		}
	}
	manifest = manifest.WithFileSize(size, s.logger)
	windowStart, windowEnd := segments.ImportWindow(manifest, s.segmentWindow)
	if err := segments.PlaceImport(r.Context(), s.catalog, segments.ImportPlacement{
		Dir:    rehydratedDir,
		Staged: segments.LocalFiles{Parquet: parquetTmp, Manifest: manifestTmp},
		Segment: catalog.ImportedSegment{
			ID:             manifest.SegmentID,
			TimeStart:      manifest.TimeStart,
			TimeEnd:        manifest.TimeEnd,
			WindowStart:    windowStart,
			WindowEnd:      windowEnd,
			RowCount:       manifest.RowCount,
			SizeBytes:      manifest.SizeBytes,
			SizeCompressed: manifest.SizeCompressed,
			ParquetSHA256:  manifest.ParquetSHA256,
			SourceNames:    sourcesJSON,
			EvictAfter:     evict,
			SchemaVersion:  manifest.SchemaVersion,
		},
	}); err != nil {
		switch {
		case errors.Is(err, segments.ErrImportExists):
			view.Error = "segment already exists: " + manifest.SegmentID
		case errors.Is(err, segments.ErrImportConflict):
			view.Error = err.Error()
		case errors.Is(err, segments.ErrImportRetry):
			s.logger.Error("import did not finish", "segment_id", manifest.SegmentID, "err", err)
			view.Error = segments.ImportRetryMessage
		default:
			view.Error = s.internalError("import failed", err)
		}
		s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
		return
	}
	view.OK = true
	view.SegmentID = manifest.SegmentID
	view.State = catalog.StateRehydrated
	view.Rows = manifest.RowCount
	view.SizeBytes = manifest.SizeBytes
	view.Persistent = importPersistent
	if evict != nil {
		view.EvictAfter = evict.Format(time.RFC3339)
	}
	s.renderHTML(w, "fragments/admin_import_result.html", view, http.StatusOK)
}

// diskFullText is the Admin view's text for a job stopped for a full
// disk (#144).
func (s *Server) diskFullText(what string) string {
	return s.disk.FloodText(what)
}

// saveFormFile copies the form file name to dst through wrap, the disk
// monitor's level-checking writer (#144).
func saveFormFile(r *http.Request, name, dst string, wrap func(io.Writer) io.Writer) error {
	f, _, err := r.FormFile(name)
	if err != nil {
		return fmt.Errorf("missing %s part: %w", name, err)
	}
	defer f.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(wrap(out), f); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// runSegmentArchive performs the single-segment archive flow on the
// admin path. It mirrors api.runArchiveJob but accepts a single segment
// so we don't need to expose api's internals here.
func (s *Server) runSegmentArchive(ctx context.Context, backend archive.Backend, jobID string, seg catalog.Segment) error {
	res, err := backend.Archive(ctx, archive.RefFromSegment(seg, s.logger))
	if res.Stdout != "" || res.Stderr != "" {
		_ = s.jobs.AttachScriptOutput(ctx, jobID, res.Stdout, res.Stderr)
	}
	if err != nil {
		return err
	}
	if err := s.catalog.MarkSegmentArchived(ctx, seg.ID, catalog.ArchiveUpdate{
		S3URL:          res.S3URL,
		ArchiveRef:     res.ArchiveRef,
		ManifestSHA256: res.ManifestSHA256,
		ParquetSHA256:  res.ParquetSHA256,
	}); err != nil {
		return err
	}
	return s.jobs.UpdateProgress(ctx, jobID, jobs.Progress{Completed: 1, Total: 1})
}

// runSegmentRehydrate rehydrates one segment through
// rehydration.Settle (#156), so a segment someone else rehydrated in the
// meantime only has its limit lengthened.
func (s *Server) runSegmentRehydrate(ctx context.Context, backend archive.Backend, jobID string, seg catalog.Segment, keep rehydration.Keep) error {
	rehydratedDir := filepath.Join(s.dataDir, "rehydrated")
	if err := os.MkdirAll(rehydratedDir, 0o755); err != nil {
		return err
	}
	retrieve := func(ctx context.Context, cur catalog.Segment) (catalog.RehydrateUpdate, error) {
		res, err := backend.Retrieve(ctx, archive.RefFromSegment(cur, s.logger), rehydratedDir)
		if res.Stdout != "" || res.Stderr != "" {
			_ = s.jobs.AttachScriptOutput(ctx, jobID, res.Stdout, res.Stderr)
		}
		if err != nil {
			return catalog.RehydrateUpdate{}, err
		}
		size, err := segments.FileSize(res.ParquetPath)
		if err != nil {
			return catalog.RehydrateUpdate{}, err
		}
		res.Manifest = res.Manifest.WithFileSize(size, s.logger)
		sourcesJSON := ""
		if len(res.Manifest.SourceNames) > 0 {
			if buf, err := json.Marshal(res.Manifest.SourceNames); err == nil {
				sourcesJSON = string(buf)
			}
		}
		return catalog.RehydrateUpdate{
			LocalPath:      res.ParquetPath,
			RowCount:       res.Manifest.RowCount,
			SizeBytes:      res.Manifest.SizeBytes,
			SizeCompressed: res.Manifest.SizeCompressed,
			ParquetSHA256:  res.Manifest.ParquetSHA256,
			SourceNames:    sourcesJSON,
			SchemaVersion:  res.Manifest.SchemaVersion,
		}, nil
	}
	opts := rehydration.SettleOptions{Logger: s.logger, Dir: rehydratedDir}
	if s.executor != nil {
		opts.Hold = s.executor.HoldForRemoval
	}
	if _, err := rehydration.Settle(ctx, s.catalog, seg.ID, keep, retrieve, opts); err != nil {
		return err
	}
	return s.jobs.UpdateProgress(ctx, jobID, jobs.Progress{Completed: 1, Total: 1, BytesDone: seg.SizeBytes, BytesTotal: seg.SizeBytes})
}

// humanBytes formats a byte count as a short string (KB/MB/GB).
func humanBytes(n int64) string {
	if n <= 0 {
		return "—"
	}
	const k = 1024
	switch {
	case n < k:
		return fmt.Sprintf("%d B", n)
	case n < k*k:
		return fmt.Sprintf("%.1f KB", float64(n)/k)
	case n < k*k*k:
		return fmt.Sprintf("%.1f MB", float64(n)/(k*k))
	default:
		return fmt.Sprintf("%.2f GB", float64(n)/(k*k*k))
	}
}

func humanCount(n int64) string {
	if n < 0 {
		return "-" + humanCount(-n)
	}
	if n < 1000 {
		return strconv.FormatInt(n, 10)
	}
	if n < 1_000_000 {
		return fmt.Sprintf("%.1fK", float64(n)/1000)
	}
	if n < 1_000_000_000 {
		return fmt.Sprintf("%.2fM", float64(n)/1_000_000)
	}
	return fmt.Sprintf("%.2fB", float64(n)/1_000_000_000)
}

// SortSegmentsByTimeDesc is exported for tests that need to validate
// ordering before paginating. Production callers rely on
// catalog.ListSegments returning newest-first already.
func SortSegmentsByTimeDesc(segs []catalog.Segment) {
	sort.SliceStable(segs, func(i, j int) bool {
		if !segs[i].WindowStart.Equal(segs[j].WindowStart) {
			return segs[i].WindowStart.After(segs[j].WindowStart)
		}
		return segs[i].ID > segs[j].ID
	})
}
