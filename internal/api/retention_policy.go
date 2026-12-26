package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/retention"
)

// #158: the retention policy as the API reads and sets it. max_age,
// max_size and archive_before_delete can be set here when config does
// not set them; config wins per field.

// retentionPolicyBodyLimit caps a PUT or DELETE body.
const retentionPolicyBodyLimit = 4 << 10

type retentionFieldJSON struct {
	// Value is a string for max_age and max_size ("" is no limit) and
	// a boolean for archive_before_delete. A value set in config keeps
	// the config's own syntax.
	Value   any    `json:"value"`
	Source  string `json:"source"`
	EnvVar  string `json:"env_var,omitempty"`
	UIValue any    `json:"ui_value"`
	Ignored bool   `json:"ignored"`
}

type retentionPolicyJSON struct {
	Fields             map[string]retentionFieldJSON `json:"fields"`
	EvaluationInterval string                        `json:"evaluation_interval"`
	ConfigPath         string                        `json:"config_path,omitempty"`
	NoLimit            bool                          `json:"no_limit"`
	Base               string                        `json:"base"`
	ChangedBy          string                        `json:"changed_by,omitempty"`
	ChangedAt          *time.Time                    `json:"changed_at,omitempty"`
}

type retentionSaveJSON struct {
	Policy  retentionPolicyJSON `json:"policy"`
	Preview retention.Preview   `json:"preview"`
}

func retentionPolicyView(v retention.View) retentionPolicyJSON {
	out := retentionPolicyJSON{
		Fields:             map[string]retentionFieldJSON{},
		EvaluationInterval: retention.FormatInterval(v.Interval),
		ConfigPath:         v.ConfigPath,
		NoLimit:            v.NoLimit,
		Base:               v.Base,
		ChangedBy:          v.ChangedBy,
	}
	if !v.ChangedAt.IsZero() {
		at := v.ChangedAt.UTC()
		out.ChangedAt = &at
	}
	for _, f := range v.Fields {
		j := retentionFieldJSON{Value: f.Value, Source: string(f.Source), EnvVar: f.EnvVar, Ignored: f.Ignored}
		if f.UIValue != nil {
			j.UIValue = *f.UIValue
		}
		if f.Field == retention.FieldArchiveBeforeDelete {
			j.Value = f.Value == "true"
			if f.UIValue != nil {
				j.UIValue = *f.UIValue == "true"
			}
		}
		out.Fields[f.Field] = j
	}
	return out
}

func (s *Server) retentionPolicyReady(w http.ResponseWriter) bool {
	if s.retentionPolicy == nil {
		writeError(w, http.StatusServiceUnavailable, "retention_unavailable",
			"retention policy not configured", nil)
		return false
	}
	return true
}

// writeRetentionPolicyError answers a Preview or Apply error.
func writeRetentionPolicyError(w http.ResponseWriter, r *http.Request, err error) {
	var invalid *retention.InvalidValueError
	var conflict *retention.ConflictError
	var confirm *retention.ConfirmationRequiredError
	switch {
	case errors.As(err, &invalid):
		writeError(w, http.StatusBadRequest, "invalid_retention_value", invalid.Message,
			map[string]any{"field": invalid.Field})
	case errors.As(err, &conflict):
		details := map[string]any{"field": conflict.Field, "source": string(conflict.Source)}
		if conflict.EnvVar != "" {
			details["env_var"] = conflict.EnvVar
		}
		writeError(w, http.StatusConflict, "retention_conflict", conflict.Error(), details)
	case errors.As(err, &confirm):
		writeError(w, http.StatusConflict, "confirmation_required",
			confirm.Error()+" by sending confirm: true", map[string]any{"preview": confirm.Preview})
	case errors.Is(err, r.Context().Err()) && r.Context().Err() != nil:
		writeError(w, 499, "client_closed", "client cancelled request", nil)
	default:
		writeInternalError(slog.Default(), w, "retention policy request failed", err)
	}
}

func (s *Server) handleRetentionPolicyGet(w http.ResponseWriter, r *http.Request) {
	if !s.retentionPolicyReady(w) {
		return
	}
	writeJSON(w, http.StatusOK, retentionPolicyView(s.retentionPolicy.View()))
}

// handleRetentionPolicyPreview answers what a PUT with the same three
// values, or a DELETE with reset=true, would do. It is a GET so a
// read-only admin token can ask and nothing is recorded.
func (s *Server) handleRetentionPolicyPreview(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.retentionPolicyReady(w) {
		return
	}
	q := r.URL.Query()
	known := map[string]bool{retention.FieldMaxAge: true, retention.FieldMaxSize: true, retention.FieldArchiveBeforeDelete: true, "reset": true}
	var unknown []string
	for k := range q {
		if !known[k] {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		writeError(w, http.StatusBadRequest, "bad_request", "unknown parameter "+unknown[0], nil)
		return
	}
	ch := retention.ResetChange()
	switch reset := q.Get("reset"); reset {
	case "true":
		for _, f := range retention.Fields {
			if q.Get(f) != "" {
				writeError(w, http.StatusBadRequest, "bad_request", "reset can't be combined with "+f, nil)
				return
			}
		}
	case "", "false":
		for _, f := range retention.Fields {
			if v := q.Get(f); v != "" {
				ch[f] = &v
			}
		}
	default:
		writeError(w, http.StatusBadRequest, "bad_request", "reset must be true or false", nil)
		return
	}
	p, err := s.retentionPolicy.Preview(r.Context(), ch)
	if err != nil {
		writeRetentionPolicyError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// retentionPolicyBody reads a PUT body: the whole set of stored values
// and confirm. A missing or null key removes that field's value.
func retentionPolicyBody(raw []byte) (retention.Change, bool, error) {
	var keys map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&keys); err != nil {
		return nil, false, errors.New("invalid JSON: " + err.Error())
	}
	if keys == nil {
		return nil, false, errors.New("invalid JSON: the body must be an object")
	}
	ch := retention.ResetChange()
	confirm := false
	for k, v := range keys {
		null := bytes.Equal(bytes.TrimSpace(v), []byte("null"))
		switch k {
		case retention.FieldMaxAge, retention.FieldMaxSize:
			if null {
				continue
			}
			var str string
			if err := json.Unmarshal(v, &str); err != nil {
				return nil, false, &retention.InvalidValueError{Field: k, Message: k + " must be a string or null"}
			}
			ch[k] = &str
		case retention.FieldArchiveBeforeDelete:
			if null {
				continue
			}
			var b bool
			if err := json.Unmarshal(v, &b); err != nil {
				return nil, false, &retention.InvalidValueError{Field: k, Message: k + " must be true, false or null"}
			}
			str := "false"
			if b {
				str = "true"
			}
			ch[k] = &str
		case "confirm":
			if err := json.Unmarshal(v, &confirm); err != nil {
				return nil, false, errors.New("confirm must be true or false")
			}
		default:
			return nil, false, errors.New("unknown key " + k)
		}
	}
	return ch, confirm, nil
}

func (s *Server) handleRetentionPolicyPut(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	// Before the body is read, so a refused body is named too.
	audit.Annotate(r.Context(), "retention.policy.update", audit.Target{Type: "retention_policy"}, nil)
	if !s.retentionPolicyReady(w) {
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, retentionPolicyBodyLimit))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "reading body: "+err.Error(), nil)
		return
	}
	ch, confirm, err := retentionPolicyBody(raw)
	if err != nil {
		var invalid *retention.InvalidValueError
		if errors.As(err, &invalid) {
			writeRetentionPolicyError(w, r, err)
			return
		}
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	s.applyRetentionPolicy(w, r, ch, confirm)
}

func (s *Server) handleRetentionPolicyDelete(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	audit.Annotate(r.Context(), "retention.policy.reset", audit.Target{Type: "retention_policy"}, nil)
	if !s.retentionPolicyReady(w) {
		return
	}
	// confirm comes from the query or from a body: some clients and
	// proxies drop a DELETE body.
	confirm := false
	switch v := r.URL.Query().Get("confirm"); v {
	case "true":
		confirm = true
	case "", "false":
	default:
		writeError(w, http.StatusBadRequest, "bad_request", "confirm must be true or false", nil)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, retentionPolicyBodyLimit))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "reading body: "+err.Error(), nil)
		return
	}
	if len(bytes.TrimSpace(raw)) > 0 {
		var body struct {
			Confirm *bool `json:"confirm"`
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
			return
		}
		if body.Confirm != nil {
			confirm = confirm || *body.Confirm
		}
	}
	s.applyRetentionPolicy(w, r, retention.ResetChange(), confirm)
}

func (s *Server) applyRetentionPolicy(w http.ResponseWriter, r *http.Request, ch retention.Change, confirm bool) {
	ctx := r.Context()
	saved, err := s.retentionPolicy.Apply(ctx, ch, confirm, retention.Reviewed{}, audit.ActorFrom(ctx).Name)
	if err != nil {
		writeRetentionPolicyError(w, r, err)
		return
	}
	p, after := saved.Preview, saved.After
	if len(saved.Written) == 0 {
		// No stored row changed, so there is nothing to record.
		audit.Skip(ctx)
	}
	audit.SetChange(ctx, retention.AuditPolicy(saved.Before), retention.AuditPolicy(after))
	details := map[string]any{"preview": retention.AuditPreview(p)}
	if confirm {
		details["confirmed"] = true
	}
	audit.Annotate(ctx, "", audit.Target{}, details)
	writeJSON(w, http.StatusOK, retentionSaveJSON{Policy: retentionPolicyView(after), Preview: p})
}
