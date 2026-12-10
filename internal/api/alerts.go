package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/dokku/logpond/internal/alerts"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/go-chi/chi/v5"
)

// Saved-query alerts (PRD §7.13, §13.29): an optional alert per saved
// query, stored in the catalog's saved_query_alerts table and checked
// by internal/alerts.
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/saved-queries/{id}/alert", s.handleGetAlert)
		r.Put("/api/saved-queries/{id}/alert", s.handlePutAlert)
		r.Delete("/api/saved-queries/{id}/alert", s.handleDeleteAlert)
		r.Get("/api/alerts", s.handleListAlerts)
		r.Post("/api/alerts/test", s.handleTestAlerts)
	})
}

const (
	alertMaxBody = 16 << 10
	// alertTestAllConcurrency bounds "Send test to all".
	alertTestAllConcurrency = 4
)

// alertRequest is the body of PUT /api/saved-queries/{id}/alert and the
// "alert" object of POST /api/saved-queries and POST /api/alerts/test.
type alertRequest struct {
	Enabled    *bool  `json:"enabled"`
	Comparator string `json:"comparator"`
	Threshold  *int64 `json:"threshold"`
	Window     string `json:"window"`
	Delivery   string `json:"delivery"`
	Target     string `json:"target"`
}

type alertDTO struct {
	SavedQueryID      string  `json:"saved_query_id"`
	Name              string  `json:"name"`
	Q                 string  `json:"q"`
	Enabled           bool    `json:"enabled"`
	Comparator        string  `json:"comparator"`
	Threshold         int64   `json:"threshold"`
	Window            string  `json:"window"`
	Delivery          string  `json:"delivery"`
	Target            string  `json:"target"`
	State             string  `json:"state"`
	TriggeredAt       *string `json:"triggered_at"`
	LastCheckedAt     *string `json:"last_checked_at"`
	LastCount         *int64  `json:"last_count"`
	LastCountExact    bool    `json:"last_count_exact"`
	LastError         *string `json:"last_error"`
	LastNotifiedAt    *string `json:"last_notified_at"`
	LastDeliveryError *string `json:"last_delivery_error"`
	CreatedAt         string  `json:"created_at"`
	UpdatedAt         string  `json:"updated_at"`
	// CreatedBy is who first created the alert (#157).
	CreatedBy *creatorDTO `json:"created_by"`
}

func toAlertDTO(a catalog.SavedQueryAlert) alertDTO {
	ts := func(t time.Time) string { return t.UTC().Format(time.RFC3339) }
	nt := func(valid bool, t time.Time) *string {
		if !valid {
			return nil
		}
		s := ts(t)
		return &s
	}
	ns := func(s string) *string {
		if s == "" {
			return nil
		}
		return &s
	}
	out := alertDTO{
		SavedQueryID:      a.SavedQueryID,
		Name:              a.Name,
		Q:                 alerts.QueryText(a.QueryJSON),
		Enabled:           a.Enabled,
		Comparator:        a.Comparator,
		Threshold:         a.Threshold,
		Window:            a.Window,
		Delivery:          a.Delivery,
		Target:            a.Target,
		State:             a.State,
		TriggeredAt:       nt(a.TriggeredAt.Valid, a.TriggeredAt.Time),
		LastCheckedAt:     nt(a.LastCheckedAt.Valid, a.LastCheckedAt.Time),
		LastCountExact:    a.LastCountExact,
		LastError:         ns(a.LastError),
		LastNotifiedAt:    nt(a.LastNotifiedAt.Valid, a.LastNotifiedAt.Time),
		LastDeliveryError: ns(a.LastDeliveryError),
		CreatedAt:         ts(a.CreatedAt),
		UpdatedAt:         ts(a.UpdatedAt),
	}
	if a.LastCount.Valid {
		n := a.LastCount.Int64
		out.LastCount = &n
	}
	return out
}

// parseAlertRule decodes and checks an alert object. prefix names the
// object in error details ("" for a PUT body, "alert." when nested). On
// error it has written the response.
func (s *Server) parseAlertRule(w http.ResponseWriter, raw json.RawMessage, savedQueryID, prefix string) (catalog.AlertRule, bool) {
	var req alertRequest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid alert JSON: "+err.Error(), map[string]any{"field": prefix + "alert"})
		return catalog.AlertRule{}, false
	}
	if req.Threshold == nil {
		writeError(w, http.StatusBadRequest, "bad_request", "threshold is required", map[string]any{"field": prefix + "threshold"})
		return catalog.AlertRule{}, false
	}
	rule := catalog.AlertRule{
		SavedQueryID: savedQueryID,
		Enabled:      req.Enabled == nil || *req.Enabled,
		Comparator:   req.Comparator,
		Threshold:    *req.Threshold,
		Window:       req.Window,
		Delivery:     req.Delivery,
		Target:       req.Target,
	}
	rule, err := alerts.NormalizeRule(rule, s.maxTimeRange)
	if err != nil {
		var fe *alerts.FieldError
		field := prefix + "alert"
		msg := err.Error()
		if errors.As(err, &fe) {
			field = prefix + fe.Field
			noun := fe.Field
			if fe.Field == "target" {
				noun = "webhook URL"
				if rule.Delivery == alerts.DeliveryScript {
					noun = "script path"
				}
			}
			msg = "alert " + noun + " " + fe.Msg
		}
		writeError(w, http.StatusBadRequest, "bad_request", msg, map[string]any{"field": field})
		return catalog.AlertRule{}, false
	}
	return rule, true
}

// createAlertForNewQuery stores the alert sent with a new saved query.
// The rule was checked before the query was inserted; if storing it
// still fails, the new saved query is removed again so the request
// leaves nothing behind.
func (s *Server) createAlertForNewQuery(ctx context.Context, rule catalog.AlertRule, now time.Time) (alertDTO, error) {
	err := s.catalog.UpsertAlert(ctx, rule, now)
	var a catalog.SavedQueryAlert
	if err == nil {
		a, err = s.catalog.GetAlert(ctx, rule.SavedQueryID)
	}
	if err != nil {
		if _, derr := s.catalog.DeleteSavedQuery(ctx, rule.SavedQueryID); derr != nil {
			s.logger.Error("removing saved query after failed alert", "err", derr)
		}
		return alertDTO{}, err
	}
	return toAlertDTO(a), nil
}

func (s *Server) handleGetAlert(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	id := chi.URLParam(r, "id")
	a, err := s.catalog.GetAlert(r.Context(), id)
	if catalog.IsNoRows(err) {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("saved query %q has no alert", id), nil)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, toAlertDTO(a))
}

func (s *Server) handlePutAlert(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	defer r.Body.Close()
	id := chi.URLParam(r, "id")
	var raw json.RawMessage
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, alertMaxBody)).Decode(&raw); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
		return
	}
	sq, _ := s.catalog.GetSavedQuery(r.Context(), id)
	audit.Annotate(r.Context(), "alert.upsert", audit.Target{Type: "alert", ID: id, Name: sq.Name}, nil)
	rule, ok := s.parseAlertRule(w, raw, id, "")
	if !ok {
		return
	}
	rule.CreatedBy = actorID(r)
	before, beforeErr := s.catalog.GetAlert(r.Context(), id)
	if err := s.catalog.UpsertAlert(r.Context(), rule, time.Now()); err != nil {
		if catalog.IsNoRows(err) {
			writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("saved query %q not found", id), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	a, err := s.catalog.GetAlert(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	if beforeErr == nil {
		audit.SetChange(r.Context(), alertChange(before.AlertRule), alertChange(a.AlertRule))
	} else {
		audit.SetChange(r.Context(), nil, alertChange(a.AlertRule))
	}
	writeJSON(w, http.StatusOK, s.alertDTO(r.Context(), a))
}

func (s *Server) handleDeleteAlert(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	id := chi.URLParam(r, "id")
	before, beforeErr := s.catalog.GetAlert(r.Context(), id)
	audit.Annotate(r.Context(), "alert.delete", audit.Target{Type: "alert", ID: id, Name: before.Name}, nil)
	ok, err := s.catalog.DeleteAlert(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("saved query %q has no alert", id), nil)
		return
	}
	if beforeErr == nil {
		audit.SetChange(r.Context(), alertChange(before.AlertRule), nil)
	}
	w.WriteHeader(http.StatusNoContent)
}

// alertDTO renders one alert with its creator.
func (s *Server) alertDTO(ctx context.Context, a catalog.SavedQueryAlert) alertDTO {
	out := toAlertDTO(a)
	out.CreatedBy = s.creators(ctx, []string{a.CreatedBy})(a.CreatedBy)
	return out
}

// alertChange is an alert's audit before/after shape: never the webhook
// URL or script path, only the delivery kind and the webhook host.
func alertChange(a catalog.AlertRule) map[string]any {
	out := map[string]any{"enabled": a.Enabled, "comparator": a.Comparator, "threshold": a.Threshold,
		"window": a.Window, "delivery": a.Delivery}
	if a.Delivery == alerts.DeliveryWebhook {
		if u, err := url.Parse(a.Target); err == nil {
			out["delivery_host"] = u.Host
		}
	}
	return out
}

func (s *Server) handleListAlerts(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "catalog not configured", nil)
		return
	}
	list, err := s.catalog.ListAlerts(r.Context(), false)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}
	out := struct {
		Alerts        []alertDTO `json:"alerts"`
		CheckInterval string     `json:"check_interval"`
	}{Alerts: make([]alertDTO, 0, len(list))}
	ids := make([]string, 0, len(list))
	for _, a := range list {
		ids = append(ids, a.CreatedBy)
	}
	creator := s.creators(r.Context(), ids)
	for _, a := range list {
		d := toAlertDTO(a)
		d.CreatedBy = creator(a.CreatedBy)
		out.Alerts = append(out.Alerts, d)
	}
	interval := alerts.DefaultInterval
	if s.alerts != nil {
		interval = s.alerts.Interval()
	}
	out.CheckInterval = formatInterval(interval)
	writeJSON(w, http.StatusOK, out)
}

// alertTestRequest is the body of POST /api/alerts/test.
type alertTestRequest struct {
	SavedQueryID string          `json:"saved_query_id"`
	Name         string          `json:"name"`
	Q            string          `json:"q"`
	Alert        json.RawMessage `json:"alert"`
}

type alertTestResult struct {
	SavedQueryID string  `json:"saved_query_id,omitempty"`
	Name         string  `json:"name"`
	Delivery     string  `json:"delivery"`
	OK           bool    `json:"ok"`
	Error        *string `json:"error"`
}

// handleTestAlerts sends test notifications: for an alert object in the
// body (the save dialog, before saving), for one saved query's stored
// alert, or with an empty body for every enabled alert.
func (s *Server) handleTestAlerts(w http.ResponseWriter, r *http.Request) {
	if s.catalog == nil || s.alerts == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "alerts not configured", nil)
		return
	}
	defer r.Body.Close()
	audit.Annotate(r.Context(), "alert.test", audit.Target{Type: "alert"}, nil)
	var req alertTestRequest
	body, err := readAllLimited(w, r, alertMaxBody)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error(), nil)
			return
		}
	}

	var targets []catalog.SavedQueryAlert
	switch {
	case len(bytes.TrimSpace(req.Alert)) > 0 && string(bytes.TrimSpace(req.Alert)) != "null":
		rule, ok := s.parseAlertRule(w, req.Alert, req.SavedQueryID, "alert.")
		if !ok {
			return
		}
		a := catalog.SavedQueryAlert{AlertRule: rule, Name: req.Name, State: catalog.AlertStateOK}
		qj, _ := json.Marshal(map[string]string{"q": req.Q})
		a.QueryJSON = string(qj)
		if req.SavedQueryID != "" {
			if sq, err := s.catalog.GetSavedQuery(r.Context(), req.SavedQueryID); err == nil {
				a.Name, a.QueryJSON = sq.Name, sq.QueryJSON
			}
			if stored, err := s.catalog.GetAlert(r.Context(), req.SavedQueryID); err == nil {
				a.State, a.TriggeredAt, a.LastCount, a.LastCountExact = stored.State, stored.TriggeredAt, stored.LastCount, stored.LastCountExact
			}
		}
		if a.Name == "" {
			a.Name = "Unsaved query"
		}
		targets = append(targets, a)
	case req.SavedQueryID != "":
		a, err := s.catalog.GetAlert(r.Context(), req.SavedQueryID)
		if catalog.IsNoRows(err) {
			writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("saved query %q has no alert", req.SavedQueryID), nil)
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
			return
		}
		targets = append(targets, a)
	default:
		list, err := s.catalog.ListAlerts(r.Context(), true)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
			return
		}
		targets = list
	}

	results := s.sendAlertTests(r.Context(), targets)
	failed := 0
	for _, res := range results {
		if !res.OK {
			failed++
		}
	}
	if len(targets) == 1 {
		audit.Annotate(r.Context(), "", audit.Target{Type: "alert", ID: targets[0].SavedQueryID, Name: targets[0].Name}, nil)
	}
	audit.Annotate(r.Context(), "", audit.Target{}, map[string]any{"sent": len(results) - failed, "failed": failed})
	writeJSON(w, http.StatusOK, struct {
		Results []alertTestResult `json:"results"`
		Sent    int               `json:"sent"`
		Failed  int               `json:"failed"`
	}{Results: results, Sent: len(results) - failed, Failed: failed})
}

func (s *Server) sendAlertTests(ctx context.Context, targets []catalog.SavedQueryAlert) []alertTestResult {
	results := make([]alertTestResult, len(targets))
	sem := make(chan struct{}, alertTestAllConcurrency)
	var wg sync.WaitGroup
	for i, a := range targets {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, a catalog.SavedQueryAlert) {
			defer wg.Done()
			defer func() { <-sem }()
			res := alertTestResult{SavedQueryID: a.SavedQueryID, Name: a.Name, Delivery: a.Delivery, OK: true}
			if err := s.alerts.SendTest(ctx, a); err != nil {
				msg := err.Error()
				res.OK, res.Error = false, &msg
			}
			results[i] = res
		}(i, a)
	}
	wg.Wait()
	return results
}

func readAllLimited(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(http.MaxBytesReader(w, r.Body, limit)); err != nil {
		return nil, fmt.Errorf("reading body: %w", err)
	}
	return buf.Bytes(), nil
}

// formatInterval spells a check interval the way the config does: "1m",
// "30s", "1h30m".
func formatInterval(d time.Duration) string {
	s := d.String()
	for _, suffix := range []string{"m0s", "h0m"} {
		if len(s) > len(suffix) && s[len(s)-len(suffix):] == suffix {
			s = s[:len(s)-len(suffix)+1]
		}
	}
	return s
}
