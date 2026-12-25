// Package ui serves Logpond's browser-facing surface: the three views
// (Search, Live tail, Admin), the /ui/* HTML-fragment endpoints that
// HTMX targets, and the embedded static asset bundle. See PRD §11
// (Frontend stack) and §14 (UI sketches).
package ui

import (
	"embed"
	"io/fs"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/auth"

	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/extraction"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingesttoken"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/retention"
)

//go:embed all:templates all:static
var assets embed.FS

// Server wires the UI views to the same executor + registries the JSON
// API uses. Each /ui/* handler delegates to those engines and renders
// the result via templates rather than JSON.
type Server struct {
	logger          *slog.Logger
	executor        *query.Executor
	facets          *facets.Registry
	promoted        *promote.Set
	promotions      *promote.Registry
	ingestTokens    *ingesttoken.Registry
	extraction      *extraction.Registry
	extractSampler  extraction.Sampler
	jobs            *jobs.Manager
	catalog         *catalog.Catalog
	retention       *retention.Evaluator
	archiveBackend  archive.Backend
	tmpl            *templates
	staticHandler   http.Handler
	maxTimeRange    int64 // seconds
	maxTermSort     time.Duration
	facetSampleSize int

	// dataDir is required by import / segment handlers to stage uploads.
	dataDir string
	// segmentWindow is segment_window, for the window of an imported
	// segment (#231).
	segmentWindow time.Duration
	// liveTailRateCap reads live_tail.rate_cap for the tail page (#310).
	liveTailRateCap func() int
	// rehydrationDays is the default rehydration time limit in days,
	// reloadable (#156). Read it through RehydrationTTLDays.
	rehydrationDays atomic.Int64

	// archiveInfo is rendered into the top bar status pill and the
	// archive pane. It is set at startup and replaced on reload (#207);
	// read it through ArchiveInfo, once per render.
	archiveInfo atomic.Pointer[ArchiveInfo]
	// retentionPolicy is the merged retention policy (#158); nil when
	// the server was built without one. Read it through retentionNow.
	retentionPolicy retention.PolicyManager
	// now is the clock the retention policy's change times are read
	// against; tests replace it.
	now func() time.Time

	// adminState carries the most-recent retention/verify/test results
	// so the admin view can re-render them after a partial-page refresh.
	adminMu    sync.Mutex
	adminState adminLiveState

	// #157: sign-in, the audit log and its read-only handle.
	auth        *auth.Service
	audit       *audit.Recorder
	auditReader *catalog.Catalog
	// disk is the free-space monitor (#144); nil turns the checks off.
	disk *diskspace.Monitor
}

// adminLiveState is the in-memory record of the most recent admin
// operations. Survives a page refresh inside the same process; resets
// on restart.
type adminLiveState struct {
	lastRetention *retentionResultView
	lastVerify    *verifyResultView
	lastTest      *testInvocationView
}

// ArchiveInfo describes the configured archive backend for display in
// the admin and top-bar surfaces.
type ArchiveInfo struct {
	Kind     string // "none", "s3", "script"
	Detail   string // human-readable summary (bucket, script path, etc.)
	Endpoint string // S3 only
	Bucket   string // S3 only
	Prefix   string // S3 only
	Path     string // script only
	Timeout  string // script only
}

// Options bundles construction parameters.
type Options struct {
	Logger         *slog.Logger
	Executor       *query.Executor
	Facets         *facets.Registry
	Promoted       *promote.Set // promoted attribute fields, for field suggestions
	Jobs           *jobs.Manager
	Catalog        *catalog.Catalog
	Retention      *retention.Evaluator
	ArchiveBackend archive.Backend
	MaxTimeRange   int64
	// MaxTermSortRange is query.max_term_sort_range (#245).
	MaxTermSortRange time.Duration
	FacetSampleSize  int
	DataDir          string
	RehydrationTTL   time.Duration
	// SegmentWindow is segment_window: the width of the window an
	// imported segment's id names (#231). Zero means one hour.
	SegmentWindow time.Duration
	Archive       ArchiveInfo
	// RetentionPolicy reads and sets the retention policy (#158).
	// Leave it unset when there is none, rather than passing a nil
	// *retention.Manager, which is not a nil interface: the Admin page
	// then shows the defaults with no Edit.
	RetentionPolicy retention.PolicyManager
	LiveTail        http.Handler
	// Promotions is the promoted attribute registry (#154): the facet
	// menu offers Promote only for fields it doesn't know.
	Promotions *promote.Registry
	// IngestTokens backs the Admin Sources tab (#160). Nil hides the
	// tab's actions behind a 503.
	IngestTokens *ingesttoken.Registry
	// Extraction and ExtractSampler back the Sources tab's extraction
	// rules (#159). Nil Extraction hides the rules.
	Extraction     *extraction.Registry
	ExtractSampler extraction.Sampler
	// Auth is sign-in (#157); nil means auth off with no banner.
	Auth *auth.Service
	// Audit and AuditReader back the Audit log tab (#157). AuditReader
	// falls back to Catalog.
	Audit       *audit.Recorder
	AuditReader *catalog.Catalog
	// Disk is the free-space monitor (#144): the Admin view's rehydrate
	// and import are refused at its flood level. Nil turns it off.
	Disk *diskspace.Monitor
	// LiveTailRateCap reads the live tail's per-client rate cap, shown
	// on the tail page (#310). Nil shows the default, 100.
	LiveTailRateCap func() int
}

// New parses templates and prepares the static handler.
func New(opts Options) (*Server, error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	tmpl, err := loadTemplates(assets)
	if err != nil {
		return nil, err
	}
	staticFS, err := fs.Sub(assets, "static")
	if err != nil {
		return nil, err
	}
	templatesFS, err := fs.Sub(assets, "templates")
	if err != nil {
		return nil, err
	}
	staticHandler, err := newStaticHandler(staticFS, templatesFS, opts.Logger)
	if err != nil {
		return nil, err
	}
	if opts.AuditReader == nil {
		opts.AuditReader = opts.Catalog
	}
	srv := &Server{
		auth:            opts.Auth,
		audit:           opts.Audit,
		auditReader:     opts.AuditReader,
		disk:            opts.Disk,
		logger:          opts.Logger,
		executor:        opts.Executor,
		facets:          opts.Facets,
		promoted:        opts.Promoted,
		promotions:      opts.Promotions,
		ingestTokens:    opts.IngestTokens,
		extraction:      opts.Extraction,
		extractSampler:  opts.ExtractSampler,
		jobs:            opts.Jobs,
		catalog:         opts.Catalog,
		retention:       opts.Retention,
		retentionPolicy: opts.RetentionPolicy,
		now:             time.Now,
		archiveBackend:  opts.ArchiveBackend,
		tmpl:            tmpl,
		staticHandler:   staticHandler,
		maxTimeRange:    opts.MaxTimeRange,
		maxTermSort:     opts.MaxTermSortRange,
		facetSampleSize: opts.FacetSampleSize,
		dataDir:         opts.DataDir,
		segmentWindow:   opts.SegmentWindow,
		liveTailRateCap: opts.LiveTailRateCap,
	}
	srv.SetRehydrationTTLDays(int(opts.RehydrationTTL / rehydration.Day))
	srv.SetArchiveInfo(opts.Archive)
	opts.Auth.SetForbiddenRenderer(srv.renderForbidden)
	return srv, nil
}

// retentionNow is the merged retention policy as of now (#158): the
// values in force, whether config or the Admin page set them.
func (s *Server) retentionNow() retention.View {
	if s.retentionPolicy == nil {
		return retention.DefaultView()
	}
	return s.retentionPolicy.View()
}

// SetArchiveInfo replaces the archive backend summary (#207). The config
// reloader calls it when it rebuilds the backend.
func (s *Server) SetArchiveInfo(info ArchiveInfo) { s.archiveInfo.Store(&info) }

// ArchiveInfo is the current archive backend summary.
func (s *Server) ArchiveInfo() ArchiveInfo {
	if p := s.archiveInfo.Load(); p != nil {
		return *p
	}
	return ArchiveInfo{}
}

// SetRehydrationTTLDays sets the default rehydration time limit in days
// (#156); 0 or below means rehydration.DefaultDays's fallback. The
// config reloader calls it.
func (s *Server) SetRehydrationTTLDays(days int) {
	s.rehydrationDays.Store(int64(rehydration.DefaultDays(days)))
}

// RehydrationTTLDays is the current default rehydration time limit in
// days.
func (s *Server) RehydrationTTLDays() int {
	return int(s.rehydrationDays.Load())
}

// Router is the subset of chi.Router the UI registers its routes on.
type Router interface {
	Get(pattern string, h http.HandlerFunc)
	Post(pattern string, h http.HandlerFunc)
	Put(pattern string, h http.HandlerFunc)
	Patch(pattern string, h http.HandlerFunc)
	Delete(pattern string, h http.HandlerFunc)
	Handle(pattern string, h http.Handler)
}

// Register wires the UI routes onto the supplied mux. The mux is the
// same chi router the JSON API uses, so /ui/* paths sit beside /api/*.
// The core routes are listed here; each feature adds its own from its
// own file with registerRoutes (see routes.go).
func (s *Server) Register(r Router) {
	r.Get("/", s.handleSearchPage)
	r.Get("/tail", s.handleTailPage)
	r.Get("/admin", s.adminTabHandler(adminTabOverview))
	r.Get("/admin/segments", s.adminTabHandler(adminTabSegments))
	r.Get("/admin/facets", s.adminTabHandler(adminTabFacets))

	r.Post("/ui/query", s.handleQuery)
	r.Post("/ui/query/count", s.handleCount)
	r.Post("/ui/search-suggest", s.handleSuggest)
	r.Get("/ui/load-more", s.handleLoadMore)

	r.Post("/ui/admin/retention/run", s.handleAdminRetentionRun)
	r.Post("/ui/admin/archive/verify", s.handleAdminArchiveVerify)
	r.Post("/ui/admin/archive/test", s.handleAdminArchiveTest)
	r.Get("/ui/admin/facets", s.handleAdminFacetsTable)
	r.Post("/ui/admin/facets", s.handleAdminFacetCreate)
	r.Patch("/ui/admin/facets/{name}", s.handleAdminFacetPatch)
	r.Delete("/ui/admin/facets/{name}", s.handleAdminFacetDelete)
	r.Get("/ui/admin/storage", s.handleAdminStorage)
	r.Get("/ui/admin/segments", s.handleAdminSegments)
	r.Post("/ui/admin/segments/{id}/archive", s.handleAdminSegmentArchive)
	r.Post("/ui/admin/segments/{id}/rehydrate", s.handleAdminSegmentRehydrate)
	r.Delete("/ui/admin/rehydrated/{id}", s.handleAdminRehydratedDelete)
	r.Get("/ui/admin/jobs/{id}", s.handleAdminJob)
	r.Post("/ui/admin/import", s.handleAdminImport)

	for _, fn := range featureRoutes {
		fn(s, r)
	}

	r.Handle("/static/*", http.StripPrefix("/static/", s.staticHandler))
}
