package api

import (
	"net/http"

	"github.com/dokku/logpond/internal/config"
	"github.com/go-chi/chi/v5"
)

func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/admin/config", s.handleAdminConfig)
	})
}

// SetConfig sets the config GET /api/admin/config shows; main calls it
// after every reload that applies (#202).
func (s *Server) SetConfig(cfg *config.Config) { s.config.Store(cfg) }

type adminConfigResponse struct {
	// Config is the effective config with its secrets blanked, keyed by
	// YAML name (config.(*Config).Effective).
	Config map[string]any `json:"config"`
	Limits *adminLimits   `json:"limits"`
}

type adminLimits struct {
	ExpectedLoad adminLoad             `json:"expected_load"`
	Host         adminHost             `json:"host"`
	Values       map[string]adminLimit `json:"values"`
	Lowered      []adminLowering       `json:"lowered"`
	Short        []string              `json:"short"`
	Warnings     []string              `json:"warnings"`
}

type adminLoad struct {
	EventSize       int64 `json:"event_size"`
	EventsPerSecond int64 `json:"events_per_second"`
}

// adminHost is the host the limits were derived for; null when unknown.
type adminHost struct {
	MemoryBytes *int64   `json:"memory_bytes"`
	CPUs        *float64 `json:"cpus"`
}

type adminLimit struct {
	Value   int64  `json:"value"`
	Unit    string `json:"unit"`
	Source  string `json:"source"`
	Setting string `json:"setting,omitempty"`
}

type adminLowering struct {
	Name string `json:"name"`
	From int64  `json:"from"`
	To   int64  `json:"to"`
}

// handleAdminConfig serves GET /api/admin/config (#202): the config in
// effect, as of the last reload, with secrets blanked, and every limit
// derived at startup with where it came from. Limits are listed from
// limits.Result.Named, so a new limit shows up here without a change.
func (s *Server) handleAdminConfig(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var resp adminConfigResponse
	if cfg := s.config.Load(); cfg != nil {
		eff, err := cfg.Effective()
		if err != nil {
			s.logger.Error("admin config: redacting the config", "err", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not redact the config", nil)
			return
		}
		resp.Config = eff
	}
	if lim := s.limits; lim != nil {
		out := &adminLimits{
			ExpectedLoad: adminLoad{EventSize: lim.Load.EventSize, EventsPerSecond: lim.Load.Rate},
			Values:       map[string]adminLimit{},
			Lowered:      []adminLowering{},
			Short:        append([]string{}, lim.Short...),
			Warnings:     append([]string{}, lim.Warnings...),
		}
		if m := lim.Host.MemoryBytes; m > 0 {
			out.Host.MemoryBytes = &m
		}
		if c := lim.Host.CPUs; c > 0 {
			out.Host.CPUs = &c
		}
		for _, n := range lim.Named() {
			out.Values[n.Name] = adminLimit{Value: n.Value, Unit: n.Unit, Source: string(n.Source), Setting: n.Setting}
		}
		for _, l := range lim.Lowered {
			out.Lowered = append(out.Lowered, adminLowering{Name: l.Name, From: l.From, To: l.To})
		}
		resp.Limits = out
	}
	writeJSON(w, http.StatusOK, resp)
}
