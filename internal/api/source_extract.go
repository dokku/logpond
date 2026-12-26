package api

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/go-chi/chi/v5"
)

// #159: a source's extraction rules (PRD §13.35). The writes are
// browser-only (rule 9a), as the other writes of a source are. The
// preview is a POST that changes nothing: it is a read (auth's
// adminReadPosts), so any admin API token can run it and it is not
// audited.
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Put("/api/admin/sources/{source}/extract", s.handlePutSourceExtract)
		r.Delete("/api/admin/sources/{source}/extract/{field}", s.handleResetSourceExtractField)
		r.Delete("/api/admin/sources/{source}/extract", s.handleResetSourceExtract)
		r.Get("/api/admin/sources/{source}/extract/versions", s.handleListSourceExtractVersions)
		r.Post("/api/admin/sources/{source}/extract/versions/{revision}/restore", s.handleRestoreSourceExtract)
		r.Post("/api/admin/sources/{source}/extract/preview", s.handlePreviewSourceExtract)
	})
}

const (
	// maxExtractBody caps a rules write: five fields of 16 paths of 256
	// characters, each of which can take 6 bytes as JSON.
	maxExtractBody = 256 << 10
	// maxExtractPreviewBody caps a preview. Its pasted lines are JSON
	// inside JSON strings, so 256 KiB of lines can take 6 times that on
	// the wire; the lines are counted against their own limit after
	// decoding.
	maxExtractPreviewBody = 2 << 20
)

type extractFieldDTO struct {
	Paths        []string                 `json:"paths"`
	Origin       string                   `json:"origin"`
	ConfigOrigin string                   `json:"config_origin,omitempty"`
	UIPaths      *[]string                `json:"ui_paths"`
	Ignored      bool                     `json:"ignored"`
	Invalid      []extraction.InvalidPath `json:"invalid,omitempty"`
}

type extractDTO struct {
	Revision  int                        `json:"revision"`
	UpdatedAt *string                    `json:"updated_at"`
	UpdatedBy *creatorDTO                `json:"updated_by"`
	Conflicts int                        `json:"conflicts"`
	Fields    map[string]extractFieldDTO `json:"fields"`
}

func toExtractDTO(v extraction.View) *extractDTO {
	d := &extractDTO{Revision: v.Revision, Conflicts: v.Conflicts, Fields: map[string]extractFieldDTO{},
		UpdatedBy: byDTO(v.UpdatedByID, v.UpdatedBy)}
	if !v.UpdatedAt.IsZero() {
		at := rfc3339(v.UpdatedAt)
		d.UpdatedAt = &at
	}
	for _, name := range extraction.Fields {
		f := v.Field(name)
		fd := extractFieldDTO{Paths: f.Paths, Origin: f.Origin, ConfigOrigin: f.ConfigOrigin, Ignored: f.Ignored, Invalid: f.Invalid}
		if fd.Paths == nil {
			fd.Paths = []string{}
		}
		if f.HasUI {
			ui := f.UIPaths
			if ui == nil {
				ui = []string{}
			}
			fd.UIPaths = &ui
		}
		d.Fields[name] = fd
	}
	return d
}

// extractOf is a source's extract object. A source the extraction
// registry doesn't know (it can differ from the token registry for a
// moment around a reload) has no rules.
func (s *Server) extractOf(source string) *extractDTO {
	if s.extraction == nil {
		return nil
	}
	v, _ := s.extraction.View(source)
	return toExtractDTO(v)
}

// sourceWithExtract is a source as the API returns it: its tokens and
// its extraction rules.
func (s *Server) sourceWithExtract(v ingesttoken.SourceView) sourceDTO {
	d := toSourceDTO(v)
	d.Extract = s.extractOf(v.Name)
	return d
}

// orphanSource is a source that is not in the config and has no tokens,
// only stored extraction rules.
func (s *Server) orphanSource(name string) sourceDTO {
	return sourceDTO{Name: name, Endpoint: "/ingest/" + name, Tokens: []ingestTokenDTO{},
		ConfigTokens: []configTokenDTO{}, Revoked: []ingestTokenDTO{}, Extract: s.extractOf(name)}
}

// sourceByName finds a source in either registry.
func (s *Server) sourceByName(name string) (sourceDTO, bool) {
	if s.ingestTokens != nil {
		if v, ok := s.ingestTokens.Source(name); ok {
			return s.sourceWithExtract(v), true
		}
	}
	if s.extraction != nil {
		if _, ok := s.extraction.View(name); ok {
			return s.orphanSource(name), true
		}
	}
	return sourceDTO{}, false
}

// extractionOn answers 503 when the server has no registry.
func (s *Server) extractionOn(w http.ResponseWriter) bool {
	if s.extraction == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "extraction rule management is not configured", nil)
		return false
	}
	return true
}

// writeExtractError maps registry errors to responses.
func writeExtractError(w http.ResponseWriter, err error) {
	var stale *extraction.StaleError
	var cf *extraction.ConfigFieldError
	var inv *extraction.InvalidError
	var lim *extraction.LimitError
	switch {
	case errors.Is(err, extraction.ErrUnknownSource):
		writeError(w, http.StatusNotFound, "unknown_source", "source is not configured", nil)
	case errors.Is(err, extraction.ErrVersionNotFound):
		writeError(w, http.StatusNotFound, "not_found", "extraction rules version not found", nil)
	case errors.Is(err, extraction.ErrConfigured):
		// A reload put the source back between the read and the delete.
		writeError(w, http.StatusConflict, "config_conflict", "the source is in the config again; read it again", nil)
	case errors.As(err, &stale):
		details := map[string]any{"revision": stale.Current}
		if stale.By != "" {
			details["updated_by"] = stale.By
		}
		writeError(w, http.StatusConflict, "extract_stale", err.Error(), details)
	case errors.As(err, &cf):
		writeError(w, http.StatusConflict, "config_conflict", err.Error(), map[string]any{"fields": cf.Fields})
	case errors.As(err, &inv):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), map[string]any{"fields": inv.Errors})
	case errors.As(err, &lim):
		writeError(w, http.StatusBadRequest, "bad_request", lim.Message, nil)
	default:
		writeInternalError(slog.Default(), w, "extraction rule request failed", err)
	}
}

// revisionParam reads the revision a body-less write expects.
func revisionParam(w http.ResponseWriter, r *http.Request) (int, bool) {
	n, err := strconv.Atoi(r.URL.Query().Get("revision"))
	if err != nil || n < 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "revision is required: the revision of the rules you read", nil)
		return 0, false
	}
	return n, true
}

// finishExtractWrite records a write and answers with the source.
func (s *Server) finishExtractWrite(w http.ResponseWriter, r *http.Request, action string, ch extraction.Change) {
	extraction.Record(r.Context(), action, ch)
	d, _ := s.sourceByName(ch.Source)
	writeJSON(w, http.StatusOK, d)
}

type putExtractRequest struct {
	Revision *int                `json:"revision"`
	Fields   map[string][]string `json:"fields"`
}

func (s *Server) handlePutSourceExtract(w http.ResponseWriter, r *http.Request) {
	if !s.extractionOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	extraction.Annotate(r.Context(), extraction.ActionUpdate, source)
	var req putExtractRequest
	if !decodeCapped(w, r, maxExtractBody, &req) {
		return
	}
	if req.Revision == nil || req.Fields == nil {
		writeError(w, http.StatusBadRequest, "bad_request", "revision and fields are required", nil)
		return
	}
	ch, err := s.extraction.Save(r.Context(), actorID(r), source, *req.Revision, req.Fields)
	if err != nil {
		writeExtractError(w, err)
		return
	}
	s.finishExtractWrite(w, r, extraction.ActionUpdate, ch)
}

func (s *Server) handleResetSourceExtractField(w http.ResponseWriter, r *http.Request) {
	if !s.extractionOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	extraction.Annotate(r.Context(), extraction.ActionReset, source)
	if _, known := s.extraction.View(source); !known {
		writeExtractError(w, extraction.ErrUnknownSource)
		return
	}
	rev, ok := revisionParam(w, r)
	if !ok {
		return
	}
	ch, err := s.extraction.ResetField(r.Context(), actorID(r), source, rev, chi.URLParam(r, "field"))
	if err != nil {
		writeExtractError(w, err)
		return
	}
	s.finishExtractWrite(w, r, extraction.ActionReset, ch)
}

// handleResetSourceExtract removes every rule of a configured source,
// or deletes the stored rules of a source that left the config.
func (s *Server) handleResetSourceExtract(w http.ResponseWriter, r *http.Request) {
	if !s.extractionOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	v, ok := s.extraction.View(source)
	if !ok {
		// Before the revision check, so an unknown source is a 404.
		extraction.Annotate(r.Context(), extraction.ActionReset, source)
		writeExtractError(w, extraction.ErrUnknownSource)
		return
	}
	if !v.Configured {
		extraction.Annotate(r.Context(), extraction.ActionDelete, source)
		ch, err := s.extraction.Delete(r.Context(), source)
		if err != nil {
			writeExtractError(w, err)
			return
		}
		extraction.Record(r.Context(), extraction.ActionDelete, ch)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	extraction.Annotate(r.Context(), extraction.ActionReset, source)
	rev, ok := revisionParam(w, r)
	if !ok {
		return
	}
	ch, err := s.extraction.ResetAll(r.Context(), actorID(r), source, rev)
	if err != nil {
		writeExtractError(w, err)
		return
	}
	s.finishExtractWrite(w, r, extraction.ActionReset, ch)
}

type extractChangeDTO struct {
	Before *[]string `json:"before"`
	After  *[]string `json:"after"`
}

type extractVersionDTO struct {
	Revision     int                         `json:"revision"`
	Action       string                      `json:"action"`
	RestoredFrom *int                        `json:"restored_from"`
	CreatedAt    string                      `json:"created_at"`
	CreatedBy    *creatorDTO                 `json:"created_by"`
	Current      bool                        `json:"current"`
	Fields       map[string][]string         `json:"fields"`
	Changes      map[string]extractChangeDTO `json:"changes"`
}

func (s *Server) handleListSourceExtractVersions(w http.ResponseWriter, r *http.Request) {
	if !s.extractionOn(w) {
		return
	}
	vs, ok := s.extraction.Versions(chi.URLParam(r, "source"))
	if !ok {
		writeExtractError(w, extraction.ErrUnknownSource)
		return
	}
	out := []extractVersionDTO{}
	for _, v := range vs {
		d := extractVersionDTO{Revision: v.Revision, Action: v.Action, CreatedAt: rfc3339(v.CreatedAt),
			CreatedBy: byDTO(v.CreatedByID, v.CreatedBy), Current: v.Current, Fields: v.Fields,
			Changes: map[string]extractChangeDTO{}}
		if v.RestoredFrom > 0 {
			from := v.RestoredFrom
			d.RestoredFrom = &from
		}
		for _, c := range v.Changes {
			cd := extractChangeDTO{}
			if c.Had {
				before := c.Before
				cd.Before = &before
			}
			if c.Has {
				after := c.After
				cd.After = &after
			}
			d.Changes[c.Field] = cd
		}
		out = append(out, d)
	}
	writeJSON(w, http.StatusOK, map[string]any{"versions": out})
}

type restoreExtractRequest struct {
	Revision *int `json:"revision"`
}

func (s *Server) handleRestoreSourceExtract(w http.ResponseWriter, r *http.Request) {
	if !s.extractionOn(w) {
		return
	}
	source := chi.URLParam(r, "source")
	extraction.Annotate(r.Context(), extraction.ActionRestore, source)
	version, err := strconv.Atoi(chi.URLParam(r, "revision"))
	if err != nil || version < 1 {
		writeExtractError(w, extraction.ErrVersionNotFound)
		return
	}
	var req restoreExtractRequest
	if !decodeCapped(w, r, maxIngestTokenBody, &req) {
		return
	}
	if req.Revision == nil {
		writeError(w, http.StatusBadRequest, "bad_request", "revision is required: the revision of the rules you read", nil)
		return
	}
	ch, err := s.extraction.Restore(r.Context(), actorID(r), source, *req.Revision, version)
	if err != nil {
		writeExtractError(w, err)
		return
	}
	s.finishExtractWrite(w, r, extraction.ActionRestore, ch)
}

type previewExtractRequest struct {
	Fields  map[string][]string `json:"fields"`
	Version int                 `json:"version"`
	Events  []string            `json:"events"`
	Limit   *int                `json:"limit"`
	Sample  *struct {
		To     string `json:"to"`
		Window string `json:"window"`
	} `json:"sample"`
}

type previewPathDTO struct {
	Path string `json:"path"`
	Hits int    `json:"hits"`
}

type previewFieldDTO struct {
	Origin        string           `json:"origin"`
	Paths         []previewPathDTO `json:"paths"`
	Matched       int              `json:"matched"`
	Total         int              `json:"total"`
	MatchedBefore int              `json:"matched_before"`
	TotalBefore   int              `json:"total_before"`
	Fallback      string           `json:"fallback"`
}

type previewValueDTO struct {
	Before         *string `json:"before,omitempty"`
	After          string  `json:"after"`
	PathBefore     string  `json:"path_before,omitempty"`
	Path           string  `json:"path,omitempty"`
	FallbackBefore string  `json:"fallback_before,omitempty"`
	Fallback       string  `json:"fallback,omitempty"`
	Changed        bool    `json:"changed"`
}

type previewEventDTO struct {
	Pasted    bool                       `json:"pasted"`
	Timestamp *string                    `json:"timestamp,omitempty"`
	Error     string                     `json:"error,omitempty"`
	TooLarge  bool                       `json:"too_large,omitempty"`
	Changed   bool                       `json:"changed"`
	Fields    map[string]previewValueDTO `json:"fields,omitempty"`
}

type previewSampleDTO struct {
	To       *string `json:"to"`
	Window   string  `json:"window"`
	Count    int     `json:"count"`
	Repinned bool    `json:"repinned,omitempty"`
}

type previewTotalsDTO struct {
	Events   int `json:"events"`
	Changed  int `json:"changed"`
	Missed   int `json:"missed"`
	TooLarge int `json:"too_large"`
}

type previewExtractResponse struct {
	Source       string                     `json:"source"`
	Revision     int                        `json:"revision"`
	Sample       previewSampleDTO           `json:"sample"`
	SamplesError string                     `json:"samples_error,omitempty"`
	Totals       previewTotalsDTO           `json:"totals"`
	Fields       map[string]previewFieldDTO `json:"fields"`
	Events       []previewEventDTO          `json:"events"`
}

func toPreviewResponse(res extraction.PreviewResult) previewExtractResponse {
	out := previewExtractResponse{Source: res.Source, Revision: res.Revision, SamplesError: res.SamplesError,
		Sample: previewSampleDTO{Window: res.Sample.Window, Count: res.Sample.Count, Repinned: res.Sample.Repinned},
		Totals: previewTotalsDTO{Events: res.Total, Changed: res.Changed, Missed: res.Missed, TooLarge: res.TooLarge},
		Fields: map[string]previewFieldDTO{}, Events: []previewEventDTO{}}
	if !res.Sample.To.IsZero() {
		to := res.Sample.To.UTC().Format(time.RFC3339Nano)
		out.Sample.To = &to
	}
	for _, f := range res.Fields {
		fd := previewFieldDTO{Origin: f.Origin, Paths: []previewPathDTO{}, Matched: f.Matched, Total: f.Total,
			MatchedBefore: f.MatchedBefore, TotalBefore: f.TotalBefore, Fallback: f.Fallback}
		for _, p := range f.Paths {
			fd.Paths = append(fd.Paths, previewPathDTO{Path: p.Path, Hits: p.Hits})
		}
		out.Fields[f.Field] = fd
	}
	for _, e := range res.Events {
		ed := previewEventDTO{Pasted: e.Pasted, Error: e.Error, TooLarge: e.TooLarge, Changed: e.Changed}
		if !e.Timestamp.IsZero() {
			ts := e.Timestamp.UTC().Format(time.RFC3339Nano)
			ed.Timestamp = &ts
		}
		if len(e.Fields) > 0 {
			ed.Fields = map[string]previewValueDTO{}
		}
		for _, v := range e.Fields {
			vd := previewValueDTO{After: v.After, Path: v.Path, Fallback: v.Fallback, Changed: v.Changed}
			if !e.Pasted {
				// A pasted line was never ingested, so it has no before.
				before := v.Before
				vd.Before, vd.PathBefore, vd.FallbackBefore = &before, v.PathBefore, v.FallbackBefore
			}
			ed.Fields[v.Field] = vd
		}
		out.Events = append(out.Events, ed)
	}
	return out
}

func (s *Server) handlePreviewSourceExtract(w http.ResponseWriter, r *http.Request) {
	if !s.extractionOn(w) {
		return
	}
	// The answer holds log content.
	w.Header().Set("Cache-Control", "no-store")
	var req previewExtractRequest
	if !decodeCapped(w, r, maxExtractPreviewBody, &req) {
		return
	}
	if req.Fields != nil && req.Version != 0 {
		writeError(w, http.StatusBadRequest, "bad_request", "give fields or version, not both", nil)
		return
	}
	opts := extraction.PreviewOptions{Fields: req.Fields, Version: req.Version, Lines: req.Events}
	if req.Limit != nil {
		if *req.Limit < 1 || *req.Limit > extraction.SampleSize {
			writeError(w, http.StatusBadRequest, "bad_request", "limit must be between 1 and 20", nil)
			return
		}
		opts.Limit = *req.Limit
	}
	if req.Sample != nil {
		// A pin that doesn't parse is not an error: the preview takes a
		// fresh sample and says so.
		to, _ := time.Parse(time.RFC3339Nano, req.Sample.To)
		opts.Pin = extraction.SamplePin{To: to, Window: req.Sample.Window}
		if opts.Pin.IsZero() {
			opts.Pin.Window = "invalid"
		}
	}
	res, err := s.extraction.Preview(r.Context(), s.extractSampler, chi.URLParam(r, "source"), opts)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		writeExtractError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toPreviewResponse(res))
}
