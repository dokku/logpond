// Package api hosts Logpond's HTTP surface: ingest, query, admin, and
// the live-tail WebSocket. Phase 2 introduces just the chi router,
// healthcheck, and the ingest handler; later phases register their
// routes against the same Server.
package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/alerts"
	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/auth"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/retention"
	"github.com/dokku/logpond/internal/uploadbody"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// maxDecompressedBody is the cap on the size of a single ingest body
// after gzip decoding (PRD §7.1). Compressed inputs that decode to more
// than this many bytes return 413.
const maxDecompressedBody = ingest.MaxBodyBytes // 32MB

// maxIngestWireBody is the most of a refused ingest body read and
// discarded so the sender sees the answer (#287): the decoded cap plus
// 64KB, since gzip of incompressible data is a little larger than the
// data. A batch declaring more is refused without reading.
const maxIngestWireBody = maxDecompressedBody + 64<<10

// Server wires extractors, the ring buffer, and the metrics handles to
// the chi router.
type Server struct {
	router   chi.Router
	logger   *slog.Logger
	buffer   *ingest.Buffer
	inflight *ingest.InflightLimiter
	metrics  *Metrics
	// sources is the configured sources' extractors and ingest auth,
	// swapped as one by SetSources (#197, #160).
	sources         atomic.Pointer[ingesttoken.Published]
	ingestTokens    *ingesttoken.Registry
	extraction      *extraction.Registry
	extractSampler  extraction.Sampler
	executor        *query.Executor
	facets          *facets.Registry
	promoted        *promote.Set
	retention       *retention.Evaluator
	retentionPolicy retention.PolicyManager
	catalog         *catalog.Catalog
	archiveBackend  archive.Backend
	jobs            *jobs.Manager
	maxTimeRange    time.Duration
	maxTermSort     time.Duration
	facetSampleSize int
	dataDir         string
	segmentWindow   time.Duration
	rehydrationDays atomic.Int64 // #156: rehydration.ttl_days, reloadable
	fanout          *ingest.Fanout
	liveTail        http.Handler
	healthCheck     func(ctx context.Context) error
	reloadHandler   http.HandlerFunc
	startTime       time.Time
	version         string
	auth            *authChecker
	alerts          *alerts.Evaluator
	promotions      *promote.Registry
	// auditPromotion annotates a promotion write for the audit log
	// (#154, filled by #157; see promoted_attributes.go). The default
	// is a no-op.
	auditPromotion promote154AuditFunc
	// access is sign-in for the UI and API (#157); auth above is the
	// per-source ingest token check.
	access      *auth.Service
	audit       *audit.Recorder
	auditReader *catalog.Catalog
	exportSlot  chan struct{}
	// disk is the free-space monitor (#144); nil turns the checks off.
	disk *diskspace.Monitor
	// config is the config in effect, swapped by SetConfig on reload,
	// and limits the limits derived at startup, for
	// GET /api/admin/config (#202). Either may be nil.
	config atomic.Pointer[config.Config]
	limits *limits.Result
	// sealer seals the open segments on demand (#392).
	sealer Sealer
}

// Metrics is the subset of the central metrics struct that the API
// package needs. Keeps the package free of a hard dependency on the
// full prometheus surface.
type Metrics = metrics.Metrics

// Options bundles construction parameters.
type Options struct {
	Logger     *slog.Logger
	Buffer     *ingest.Buffer
	Metrics    *Metrics
	Extractors map[string]*ingest.Extractor
	Executor   *query.Executor
	Facets     *facets.Registry
	Promoted   *promote.Set // promoted attribute fields, for field suggestions
	Retention  *retention.Evaluator
	// RetentionPolicy reads and sets the retention policy (#158).
	// Leave it unset when there is none: the routes then answer 503.
	RetentionPolicy retention.PolicyManager
	Catalog         *catalog.Catalog
	ArchiveBackend  archive.Backend
	Jobs            *jobs.Manager
	MaxTimeRange    time.Duration
	// MaxTermSortRange is query.max_term_sort_range (#245).
	MaxTermSortRange time.Duration
	FacetSampleSize  int
	DataDir          string
	RehydrationTTL   time.Duration
	// SegmentWindow is segment_window: the width of the window an
	// imported segment's id names (#231). Zero means one hour.
	SegmentWindow time.Duration
	Fanout        *ingest.Fanout
	LiveTail      http.Handler
	// Disk is the free-space monitor (#144): ingest, rehydrate and
	// import are refused at its flood level. Nil turns the checks off.
	Disk *diskspace.Monitor
	// HealthCheck is called from GET /healthz. A nil error returns 200
	// with status=ok; a non-nil error returns 503 with the reason.
	HealthCheck func(ctx context.Context) error
	// Reload is the handler bound to POST /api/admin/reload (§13.20).
	// Wired by main once the reload coordinator is built.
	Reload http.HandlerFunc
	// StartTime is used to compute /healthz's uptime field. Defaults to
	// the moment New is called when zero.
	StartTime time.Time
	// Version is reported by /healthz.
	Version string
	// IngestAuth is the first published set of extractors and ingest
	// tokens (#160); later ones come through SetSources. Nil uses
	// Extractors with every source open.
	IngestAuth *ingesttoken.Published
	// IngestTokens manages ingest tokens from the API (#160). Nil leaves
	// the /api/admin/sources endpoints answering 503.
	IngestTokens *ingesttoken.Registry
	// Extraction holds each source's extraction rules (#159), and
	// ExtractSampler finds the stored events a rules preview reads. Nil
	// Extraction leaves the extract endpoints answering 503 and the
	// sources without an extract object; nil ExtractSampler previews
	// pasted lines only.
	Extraction     *extraction.Registry
	ExtractSampler extraction.Sampler
	// Alerts sends saved-query alert test notifications (§13.29). Nil
	// leaves the alert endpoints storing rules but unable to send.
	Alerts *alerts.Evaluator
	// Inflight bounds the decoded body bytes held by in-flight ingest
	// requests (memory_limits.ingest_requests). Nil places no limit.
	Inflight *ingest.InflightLimiter
	// Promotions manages promoted attributes from the UI and API
	// (#154). Nil leaves those endpoints answering 503.
	Promotions *promote.Registry
	// Auth is sign-in for the UI and API (#157). Nil means auth off
	// with no banner.
	Auth *auth.Service
	// Audit records write requests and other changes (#157). Nil
	// records nothing.
	Audit *audit.Recorder
	// AuditReader is a read-only catalog handle for audit log reads.
	// Nil falls back to Catalog.
	AuditReader *catalog.Catalog
	// Config is the config in effect and Limits the limits derived at
	// startup, shown by GET /api/admin/config (#202). Nil shows null.
	Config *config.Config
	Limits *limits.Result
	// Sealer seals the open segments on demand for
	// POST /api/admin/segments/seal (#392). Nil answers 503.
	Sealer Sealer
}

// New builds a Server with all currently-implemented routes registered.
func New(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	r := chi.NewRouter()
	// First, so every answer has the headers, refusals and panics too.
	r.Use(frameHeaders)
	// CapturePeer records the raw TCP peer before RealIP rewrites
	// RemoteAddr from forwarding headers anyone can send.
	r.Use(auth.CapturePeer(opts.Auth.PeerOptions(opts.Logger)))
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(auth.Access(auth.AccessOptions{Service: opts.Auth, Audit: opts.Audit, Router: r, Logger: opts.Logger}))

	start := opts.StartTime
	if start.IsZero() {
		start = time.Now().UTC()
	}
	version := opts.Version
	if version == "" {
		version = "0.0.0-dev"
	}

	var authCounter *prometheus.CounterVec
	if opts.Metrics != nil {
		authCounter = opts.Metrics.IngestAuthFailuresTotal
	}
	s := &Server{
		router:          r,
		logger:          opts.Logger,
		buffer:          opts.Buffer,
		inflight:        opts.Inflight,
		metrics:         opts.Metrics,
		executor:        opts.Executor,
		facets:          opts.Facets,
		promoted:        opts.Promoted,
		retention:       opts.Retention,
		retentionPolicy: opts.RetentionPolicy,
		catalog:         opts.Catalog,
		archiveBackend:  opts.ArchiveBackend,
		jobs:            opts.Jobs,
		maxTimeRange:    opts.MaxTimeRange,
		maxTermSort:     opts.MaxTermSortRange,
		facetSampleSize: opts.FacetSampleSize,
		dataDir:         opts.DataDir,
		segmentWindow:   opts.SegmentWindow,
		fanout:          opts.Fanout,
		liveTail:        opts.LiveTail,
		healthCheck:     opts.HealthCheck,
		reloadHandler:   opts.Reload,
		startTime:       start,
		version:         version,
		auth:            newAuthChecker(opts.Logger, authCounter),
		alerts:          opts.Alerts,
		promotions:      opts.Promotions,
		auditPromotion:  promoteAudit,
		access:          opts.Auth,
		audit:           opts.Audit,
		auditReader:     opts.AuditReader,
		exportSlot:      make(chan struct{}, 1),
		disk:            opts.Disk,
		limits:          opts.Limits,
		ingestTokens:    opts.IngestTokens,
		extraction:      opts.Extraction,
		extractSampler:  opts.ExtractSampler,
		sealer:          opts.Sealer,
	}
	s.config.Store(opts.Config)
	if s.auditReader == nil {
		s.auditReader = opts.Catalog
	}
	s.SetRehydrationTTLDays(int(opts.RehydrationTTL / rehydration.Day))
	if opts.IngestAuth != nil {
		s.SetSources(opts.IngestAuth)
	} else {
		s.SetSources(ingesttoken.StaticPublished(opts.Extractors, nil))
	}

	r.Get("/healthz", s.handleHealthz)
	if opts.Metrics != nil && opts.Metrics.Registry != nil {
		r.Method(http.MethodGet, "/metrics", promhttp.HandlerFor(opts.Metrics.Registry, promhttp.HandlerOpts{}))
	}
	r.Post("/ingest/{source_name}", s.timeIngest(s.handleIngest))
	r.Post("/api/query", s.handleQuery)
	r.Post("/api/query/count", s.handleQueryCount)
	r.Post("/api/parse-query", s.handleParseQuery)
	r.Post("/api/search-suggest", s.handleSearchSuggest)
	r.Get("/api/facets", s.handleListFacets)
	r.Post("/api/facets", s.handleCreateFacet)
	r.Patch("/api/facets/{name}", s.handlePatchFacet)
	r.Delete("/api/facets/{name}", s.handleDeleteFacet)
	r.Post("/api/admin/retention/run", s.handleRetentionRun)
	// #158: the retention policy. The preview is a GET, so a read-only
	// admin token can ask and nothing is recorded.
	r.Get("/api/admin/retention/policy", s.handleRetentionPolicyGet)
	r.Get("/api/admin/retention/policy/preview", s.handleRetentionPolicyPreview)
	r.Put("/api/admin/retention/policy", s.handleRetentionPolicyPut)
	r.Delete("/api/admin/retention/policy", s.handleRetentionPolicyDelete)
	r.Post("/api/admin/reload", s.handleReload)
	r.Post("/api/archive", s.handleArchive)
	r.Post("/api/admin/archive/verify", s.handleArchiveVerify)
	r.Get("/api/admin/archive/capabilities", s.handleArchiveCapabilities)
	r.Post("/api/rehydrate", s.handleRehydrate)
	r.Delete("/api/rehydrated/{id}", s.handleDeleteRehydrated)
	r.Post("/api/import", s.handleImport)
	r.Get("/api/jobs/{id}", s.handleGetJob)
	r.Get("/api/segments", s.handleListSegments)
	if s.liveTail != nil {
		r.Get("/api/query/stream", s.liveTail.ServeHTTP)
	}
	// Feature routes register themselves from their own files; see
	// routes.go.
	for _, fn := range featureRoutes {
		fn(s, r)
	}

	return s
}

const frameAncestors = "frame-ancestors 'self'"

// frameHeaders lets only Logpond's own pages frame a response (#412): in
// another site's frame a visitor's click sends a same-origin request,
// which no origin check can refuse. X-Frame-Options is for browsers
// without frame-ancestors. A handler that sets its own
// Content-Security-Policy must add frameAncestors to it.
func frameHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Frame-Options", "SAMEORIGIN")
		w.Header().Set("Content-Security-Policy", frameAncestors)
		next.ServeHTTP(w, r)
	})
}

// SetRehydrationTTLDays sets the default time limit for rehydrated and
// imported segments (rehydration.ttl_days). It is applied at startup and
// after every reload; 0 or below means 7 (#156).
func (s *Server) SetRehydrationTTLDays(days int) {
	s.rehydrationDays.Store(int64(rehydration.DefaultDays(days)))
}

// RehydrationTTLDays is the current default time limit, in days.
func (s *Server) RehydrationTTLDays() int { return int(s.rehydrationDays.Load()) }

// Handler returns the http.Handler. Use this to mount the server in
// an http.Server.
func (s *Server) Handler() http.Handler { return s.router }

// Router exposes the underlying chi router so external packages (the
// UI server, primarily) can register additional routes onto the same
// tree. Keeps /api/* and /ui/* sharing one mux without forcing the api
// package to import the ui package.
func (s *Server) Router() chi.Router { return s.router }

// SetSources replaces the configured sources: the extractor for each
// source and the ingest auth (#160), published together so a request
// never pairs a source's extractor from one config with its tokens
// from another (#197). Called at startup and by the ingest token
// registry after a reload or an admin write; requests that started
// earlier finish with the previous set.
func (s *Server) SetSources(p *ingesttoken.Published) {
	s.sources.Store(p)
}

// healthzResponse mirrors PRD §13.24's success body. On 503 we add a
// `reason` field describing what failed.
type healthzResponse struct {
	Status        string `json:"status"`
	UptimeSeconds int64  `json:"uptime_seconds"`
	Version       string `json:"version"`
	Reason        string `json:"reason,omitempty"`
	// Warnings name trouble that a restart does not help and that
	// ingest works beside (#443); the answer stays 200.
	Warnings []string `json:"warnings,omitempty"`
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	uptime := int64(time.Since(s.startTime).Seconds())
	resp := healthzResponse{
		Status:        "ok",
		UptimeSeconds: uptime,
		Version:       s.version,
	}
	if w := s.executor.UnopenedWarning(); w != "" {
		resp.Warnings = []string{w}
	}
	if s.healthCheck != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.healthCheck(ctx); err != nil {
			resp.Status = "unhealthy"
			resp.Reason = err.Error()
			writeJSON(w, http.StatusServiceUnavailable, resp)
			return
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleReload(w http.ResponseWriter, r *http.Request) {
	audit.Annotate(r.Context(), "config.reload", audit.Target{Type: "setting", Name: "config"}, nil)
	if s.reloadHandler == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "reload not configured", nil)
		return
	}
	s.reloadHandler(w, r)
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	sourceName := chi.URLParam(r, "source_name")
	// One load: the extractor and the tokens come from the same config.
	src := s.sources.Load()
	sa := src.Auth.Source(sourceName)
	// #412: a page on another website can't know a source's token, so
	// only a source without that requirement needs the check.
	if sa == nil || !sa.Required {
		if code := s.access.RefuseIngest(w, r); code != "" {
			s.metrics.IngestRefused(code)
			return
		}
	}
	ex, ok := src.Extractors[sourceName]
	if !ok {
		writeError(w, http.StatusNotFound, "unknown_source", fmt.Sprintf("source %q is not configured", sourceName), nil)
		return
	}

	if s.auth != nil && !s.auth.check(w, r, sourceName, sa) {
		return
	}

	if !acceptableContentType(r.Header.Get("Content-Type")) {
		writeError(w, http.StatusUnsupportedMediaType, "bad_request",
			"Content-Type must be application/x-ndjson or application/json", nil)
		return
	}

	// At the disk reserve ingest pauses (#144). Checked after the auth
	// check, so an unauthenticated caller learns nothing about the disk,
	// and before anything is read or reserved.
	if s.disk.Level() == diskspace.LevelFlood {
		snap := s.disk.Last()
		s.metrics.IngestRefused(metrics.RefusedDiskFull)
		w.Header().Set("Retry-After", "30")
		writeError(w, http.StatusTooManyRequests, "disk_full",
			fmt.Sprintf("disk is nearly full (%d bytes free, %d reserved); ingest is paused", snap.Free, snap.Reserve), nil)
		// #287: the batch is read and discarded before the answer goes
		// out, so a sender that writes the whole request before reading
		// gets the 429 and its Retry-After rather than a reset. Only this
		// refusal drains: it can last for minutes, and nothing has read
		// the body yet. The accepted path is untouched.
		uploadbody.DrainUnread(w, r, uploadbody.Options{Max: maxIngestWireBody, DrainUnknownLength: true})
		return
	}

	// Once Logpond is stopping nothing more is accepted (#166). Checked
	// before the body is read; Append checks again, closing the race.
	if s.buffer.Closed() {
		s.refuseShuttingDown(w)
		return
	}

	// The reservation covers the decoded body while it is read and the
	// request's events until they are in the ring buffer (or refused).
	res := s.inflight.Reserve()
	defer res.Release()

	body, err := s.readBody(r, res)
	if err != nil {
		if errors.Is(err, errInflightFull) {
			s.metrics.IngestRefused(metrics.RefusedIngestBusy)
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "ingest_busy",
				"in-flight ingest requests are at their memory limit; retry after backoff", nil)
			return
		}
		if errors.Is(err, errPayloadTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large",
				fmt.Sprintf("decoded body exceeds %d bytes", maxDecompressedBody), nil)
			return
		}
		if errors.Is(err, errUnsupportedEncoding) {
			writeError(w, http.StatusUnsupportedMediaType, "bad_request",
				"only Content-Encoding: gzip is supported", nil)
			return
		}
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}

	accepted, skipped, outOfRange, events := s.parseAndExtract(sourceName, ex, body)
	// Counted before the buffer takes the events.
	whole := 0
	for i := range events {
		if !events[i].IsSplit() {
			whole++
		}
	}

	if err := s.buffer.Append(events); err != nil {
		if errors.Is(err, ingest.ErrBufferFull) {
			s.metrics.IngestRefused(metrics.RefusedBufferFull)
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "buffer_full",
				"ingest buffer is full; retry after backoff", nil)
			return
		}
		if errors.Is(err, ingest.ErrBufferClosed) {
			s.refuseShuttingDown(w)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), nil)
		return
	}

	if s.metrics != nil {
		if accepted > 0 {
			s.metrics.IngestEventsTotal.WithLabelValues(sourceName).Add(float64(accepted))
		}
		if whole > 0 {
			s.metrics.IngestWholeLineEventsTotal.WithLabelValues(sourceName).Add(float64(whole))
		}
		if skipped > 0 {
			s.metrics.IngestSkippedLinesTotal.WithLabelValues(sourceName, "parse_error").Add(float64(skipped))
		}
		if outOfRange > 0 {
			s.metrics.IngestTimestampOutOfRangeTotal.WithLabelValues(sourceName).Add(float64(outOfRange))
		}
	}

	writeJSON(w, http.StatusAccepted, map[string]int{"accepted": accepted, "skipped": skipped})
}

// refuseShuttingDown answers an ingest request that arrives once
// Logpond has begun to stop: 503 shutting_down, retry in 5s (#166).
func (s *Server) refuseShuttingDown(w http.ResponseWriter) {
	if s.metrics != nil {
		s.metrics.IngestRefused(metrics.RefusedShuttingDown)
	}
	w.Header().Set("Retry-After", "5")
	writeError(w, http.StatusServiceUnavailable, "shutting_down",
		"logpond is shutting down; retry after backoff", nil)
}

// parseAndExtract extracts every line of body. outOfRange counts the
// accepted events whose numeric timestamp could not be stored (#324).
func (s *Server) parseAndExtract(source string, ex *ingest.Extractor, body []byte) (accepted, skipped, outOfRange int, events []ingest.Event) {
	events = make([]ingest.Event, 0)

	for rest := body; len(rest) > 0; {
		var line []byte
		line, rest = nextLine(rest)
		if len(line) == 0 {
			// PRD §7.1: empty lines are silently skipped and don't count.
			continue
		}
		ev, err := ex.Extract(line)
		if err != nil {
			skipped++
			s.logger.Warn("ingest line skipped", "source", source, "err", err)
			continue
		}
		if ev.Attributes[ingest.TimestampOutOfRangeAttribute] == true {
			outOfRange++
		}
		events = append(events, ev)
		accepted++
	}
	return accepted, skipped, outOfRange, events
}

var (
	errPayloadTooLarge     = errors.New("payload too large")
	errUnsupportedEncoding = errors.New("unsupported encoding")
	errInflightFull        = errors.New("in-flight ingest memory limit reached")
)

// minBodyBuffer is the first buffer size for a body whose decoded size
// is not known up front (gzip, or no Content-Length).
const minBodyBuffer = 64 << 10 // 64KB

// readBody reads the decoded request body, holding res against the
// in-flight limit for every byte of buffer it allocates. A body with a
// Content-Length and no encoding reserves exactly that many bytes before
// reading anything. A gzip or chunked body, whose decoded size is not
// known up front, reserves a first buffer and then each larger buffer
// before allocating it; if a reservation does not fit, reading stops
// and errInflightFull is returned. See
// docs/internals/notes/136-ingest-inflight.md.
func (s *Server) readBody(r *http.Request, res *ingest.Reservation) ([]byte, error) {
	defer r.Body.Close()

	enc := strings.TrimSpace(r.Header.Get("Content-Encoding"))
	switch enc {
	case "", "identity", "gzip":
	default:
		return nil, errUnsupportedEncoding
	}

	if enc != "gzip" && r.ContentLength >= 0 {
		if r.ContentLength > maxDecompressedBody {
			return nil, errPayloadTooLarge
		}
		if !res.Grow(r.ContentLength) {
			return nil, errInflightFull
		}
		buf := make([]byte, r.ContentLength)
		if _, err := io.ReadFull(r.Body, buf); err != nil {
			return nil, fmt.Errorf("reading body: %w", err)
		}
		return buf, nil
	}

	first := int64(minBodyBuffer)
	if enc == "gzip" && r.ContentLength > 0 {
		// Logs typically compress 5-10x; start at 4x the compressed size
		// so most bodies need at most one or two larger buffers.
		first = max(first, min(r.ContentLength*4, maxDecompressedBody+1))
	}
	if !res.Grow(first) {
		return nil, errInflightFull
	}

	var src io.Reader = r.Body
	if enc == "gzip" {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, fmt.Errorf("decoding gzip: %w", err)
		}
		defer gz.Close()
		src = gz
	}
	return readReserved(src, res, first)
}

// readReserved reads src into a buffer of first bytes (already reserved
// in res), doubling it as needed up to one byte over the body cap. Each
// larger buffer is reserved before it is allocated, and the old one is
// released only after it has been copied, so the reservation always
// covers the memory the read holds.
func readReserved(src io.Reader, res *ingest.Reservation, first int64) ([]byte, error) {
	// +1 lets us distinguish "exactly at the cap" from "over the cap".
	const ceiling = maxDecompressedBody + 1
	buf := make([]byte, 0, first)
	for {
		if len(buf) == cap(buf) {
			if int64(cap(buf)) >= ceiling {
				return nil, errPayloadTooLarge
			}
			next := min(int64(cap(buf))*2, ceiling)
			if !res.Grow(next) {
				return nil, errInflightFull
			}
			grown := make([]byte, len(buf), next)
			copy(grown, buf)
			res.Shrink(int64(cap(buf)))
			buf = grown
		}
		n, err := src.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("reading body: %w", err)
		}
	}
	if int64(len(buf)) > maxDecompressedBody {
		return nil, errPayloadTooLarge
	}
	return buf, nil
}

// nextLine returns the first NDJSON line of body and the rest after its
// terminator. Lines end at `\n`; a `\r` right before it is dropped. An
// empty line comes back as a zero-length slice so the caller can apply
// its skip-empty-line policy. Iterating this way keeps no slice of line
// headers, which for a body of very short lines would be several times
// the body's size.
func nextLine(body []byte) (line, rest []byte) {
	i := bytes.IndexByte(body, '\n')
	if i < 0 {
		return body, nil
	}
	line = body[:i]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	return line, body[i+1:]
}

func acceptableContentType(ct string) bool {
	if ct == "" {
		return true
	}
	// Strip parameters such as "; charset=utf-8".
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = ct[:i]
	}
	switch strings.ToLower(strings.TrimSpace(ct)) {
	case "application/x-ndjson", "application/json", "application/ndjson":
		return true
	}
	return false
}

// errorEnvelope mirrors PRD §13.1's uniform error envelope.
type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

func writeError(w http.ResponseWriter, status int, code, message string, details map[string]any) {
	writeJSON(w, status, errorEnvelope{Error: errorBody{Code: code, Message: message, Details: details}})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
