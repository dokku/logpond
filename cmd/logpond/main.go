package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/auth"

	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/dokku/logpond/internal/alerts"
	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/archive"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/jobs"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/rehydration"
	"github.com/dokku/logpond/internal/retention"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/ui"
	"github.com/dokku/logpond/internal/ws"
)

var version = "0.0.0-dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "logpond:", err)
		var ee *exitError
		if errors.As(err, &ee) {
			os.Exit(ee.code)
		}
		os.Exit(1)
	}
}

func run() error {
	// Subcommands are dispatched before flag.Parse so they can each
	// own their own flag handling without colliding with the server's
	// --version flag.
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "gen-token":
			return runGenToken(os.Args[2:])
		case "read":
			return runRead(os.Args[2:], os.Stdout, os.Stderr)
		}
	}

	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("logpond", version)
		return nil
	}

	configPath := os.Getenv("LOGPOND_CONFIG")
	if configPath == "" {
		configPath = "/etc/logpond/config.yaml"
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return fmt.Errorf("ensuring data_dir %s: %w", cfg.DataDir, err)
	}

	redactedJSON, _ := json.Marshal(cfg.Redacted())
	logger.Info("logpond starting",
		"version", version,
		"config_path", configPath,
		"data_dir", cfg.DataDir,
		"listen", fmt.Sprintf("%s:%d", cfg.ListenAddress, cfg.Port),
		"config", json.RawMessage(redactedJSON),
	)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	catalogPath := filepath.Join(cfg.DataDir, "catalog.db")
	cat, err := catalog.Open(ctx, catalogPath, nil)
	if err != nil {
		return fmt.Errorf("opening catalog: %w", err)
	}
	defer func() {
		if err := cat.Close(); err != nil {
			logger.Warn("closing catalog", "err", err)
		}
	}()

	applied, err := cat.AppliedMigrations(ctx)
	if err != nil {
		return fmt.Errorf("reading migrations: %w", err)
	}
	logger.Info("catalog ready", "path", catalogPath, "migrations", applied)

	// #192: every internal limit derives from the expected event size
	// and rate, capped to the host's memory.
	rt, err := buildRuntime(cfg, goMemFromEnv(), limits.DetectHost(), debug.SetMemoryLimit)
	if err != nil {
		return err
	}
	lim, buf, inflight := rt.limits, rt.buffer, rt.inflight
	logLimits(logger, lim)
	logger.Info("ring buffer ready", "limit_bytes", lim.RingBuffer.Bytes, "source", lim.RingBuffer.Source)

	startTime := time.Now().UTC()
	liveTailRef := &liveTailRef{}
	m := metrics.New(metrics.Options{
		FillRatio:           buf.FillRatio,
		IngestInflightBytes: func() float64 { return float64(inflight.Bytes()) },
		LiveTailClients:     func() float64 { return float64(liveTailRef.clientCount()) },
	})
	m.SetLimits(lim)

	extractors := make(map[string]*ingest.Extractor, len(cfg.Sources))
	for _, src := range cfg.Sources {
		extractors[src.Name] = ingest.NewExtractor(ingest.SourceFromConfig(src.Name, src.Extract))
	}
	initialTokens := buildTokenMap(cfg)

	window, err := config.ParseDuration(cfg.SegmentWindow)
	if err != nil {
		return fmt.Errorf("parsing segment_window: %w", err)
	}
	sealInterval, err := config.ParseDuration(cfg.SealingInterval)
	if err != nil {
		return fmt.Errorf("parsing sealing_interval: %w", err)
	}
	// promoted is shared by sealing, queries, suggestions and live tail.
	// promotions merges the config list with UI/API promotions from the
	// catalog (#154, config wins) and stores the result in promoted; it
	// loads before Recover so recovery seals include UI promotions, and
	// a config reload re-merges (PRD §7.11.2).
	promoted := promote.NewSet(nil)
	promotions := promote.NewRegistry(cat, promoted, logger)
	if err := promotions.Load(ctx, cfg.Promoted()); err != nil {
		return fmt.Errorf("loading promoted attributes: %w", err)
	}
	segOpts := segments.Options{
		DataDir:      cfg.DataDir,
		Window:       window,
		SealGrace:    sealInterval,
		Catalog:      cat,
		Logger:       logger,
		Promoted:     promoted,
		SealObserver: metrics.SealObserver{M: m},
	}
	segOpts.ApplyLimits(lim)
	mgr, err := segments.New(segOpts)
	if err != nil {
		return fmt.Errorf("starting segment manager: %w", err)
	}
	defer func() {
		if err := mgr.Close(); err != nil {
			logger.Warn("closing segment manager", "err", err)
		}
	}()

	rec, err := mgr.Recover(ctx)
	if err != nil {
		return fmt.Errorf("recovering segments: %w", err)
	}
	logger.Info("segment recovery complete",
		"active_registered", len(rec.ActiveRegistered),
		"sealed_registered", len(rec.SealedRegistered),
		"orphans_moved", len(rec.OrphansMoved),
		"lost_marked", len(rec.LostMarked),
	)

	fanout := ingest.NewFanout()
	flushObs := metrics.FlushObserver{M: m}
	flusher := ingest.NewFlusher(buf, time.Second, 0, func(ctx context.Context, batch []ingest.Event) ([]ingest.Event, error) {
		flushStart := time.Now()
		err := mgr.Flush(ctx, batch)
		flushObs.ObserveFlush(err == nil, time.Since(flushStart))
		if err == nil {
			fanout.Publish(batch)
			return nil, nil
		}
		// Live tail only shows stored events; the flusher retries the
		// rest (#165).
		var fe *segments.FlushError
		if !errors.As(err, &fe) {
			return batch, err
		}
		if len(fe.Stored) > 0 {
			fanout.Publish(fe.Stored)
		}
		return fe.Unstored, err
	}, logger)
	flusher.OnDrop(func(events []ingest.Event, _ error) {
		m.IngestEventsDroppedTotal.Add(float64(len(events)))
	})
	liveTail := ws.New(ws.Options{Fanout: fanout, Logger: logger, Promoted: promoted})
	liveTailRef.set(liveTail)

	maxTimeRange, err := config.ParseDuration(cfg.Query.MaxTimeRange)
	if err != nil {
		return fmt.Errorf("parsing query.max_time_range: %w", err)
	}
	executor := query.NewExecutor(cat, mgr, logger)
	executor.SetPromoted(promoted)

	facetRegistry := facets.New(facets.Options{Catalog: cat, Logger: logger})
	if err := facetRegistry.Load(ctx, cfg); err != nil {
		return fmt.Errorf("loading facets: %w", err)
	}
	for _, warn := range facetRegistry.Warnings() {
		logger.Warn("facet registry warning", "msg", warn)
	}

	archiveBackend, err := buildArchiveBackend(ctx, cfg, logger, metrics.ScriptInvocationObserver{M: m})
	if err != nil {
		return fmt.Errorf("configuring archive backend: %w", err)
	}

	// #157: the audit log and sign-in. The reader is a read-only handle
	// for audit log reads, so a slow search never holds the write
	// connection.
	auditReader, err := catalog.OpenReader(ctx, catalogPath)
	if err != nil {
		return fmt.Errorf("opening audit reader: %w", err)
	}
	defer func() { _ = auditReader.Close() }()
	recorder := audit.New(audit.Options{
		Catalog:   cat,
		Logger:    logger,
		Retention: cfg.Audit.RetentionDuration(),
		Events:    m.AuditEventsTotal,
		Dropped:   m.AuditDroppedTotal,
	})
	authSvc, err := auth.New(ctx, auth.Options{Config: cfg.Auth, Catalog: cat, Audit: recorder, Logger: logger, Failures: m.AuthFailuresTotal})
	if err != nil {
		return fmt.Errorf("configuring auth: %w", err)
	}
	if err := authSvc.Bootstrap(ctx); err != nil {
		return fmt.Errorf("bootstrap admin: %w", err)
	}
	warnAuth(cfg, logger)

	retentionEval, retentionInterval, err := buildRetention(cfg, cat, archiveBackend, recorder, logger)
	if err != nil {
		return fmt.Errorf("configuring retention: %w", err)
	}

	jobManager, err := jobs.New(jobs.Options{Catalog: cat, Logger: logger})
	if err != nil {
		return fmt.Errorf("configuring jobs manager: %w", err)
	}

	alertEval, err := buildAlerts(cfg, cat, executor, maxTimeRange, m, logger)
	if err != nil {
		return fmt.Errorf("configuring alerts: %w", err)
	}

	rehydrationTTL := time.Duration(rehydration.DefaultDays(cfg.Rehydration.TTLDays)) * rehydration.Day

	reloader := newReloader(configPath, cfg, facetRegistry, logger)
	reloader.promotions = promotions
	reloader.audit = recorder
	reloader.limits = lim
	reloader.detectHost = limits.DetectHost
	reloader.metrics = m

	healthCheck := func(ctx context.Context) error {
		if cat == nil {
			return fmt.Errorf("catalog not initialized")
		}
		if err := cat.DB().PingContext(ctx); err != nil {
			return fmt.Errorf("catalog unreachable: %w", err)
		}
		if buf != nil && buf.FillRatio() >= 1.0 {
			return fmt.Errorf("ingest ring buffer full")
		}
		return nil
	}

	srv, uiSrv, err := newRouter(routerDeps{API: api.Options{
		Logger:          logger,
		Buffer:          buf,
		Inflight:        inflight,
		Metrics:         m,
		Extractors:      extractors,
		Executor:        executor,
		Facets:          facetRegistry,
		Promoted:        promoted,
		Promotions:      promotions,
		Retention:       retentionEval,
		Catalog:         cat,
		ArchiveBackend:  archiveBackend,
		Jobs:            jobManager,
		MaxTimeRange:    maxTimeRange,
		FacetSampleSize: cfg.Facets.SegmentSampleSize,
		DataDir:         cfg.DataDir,
		RehydrationTTL:  rehydrationTTL,
		Fanout:          fanout,
		LiveTail:        http.HandlerFunc(liveTail.Handle),
		HealthCheck:     healthCheck,
		Reload:          reloader.HandleReload,
		StartTime:       startTime,
		Version:         version,
		IngestTokens:    initialTokens,
		Alerts:          alertEval,
		Auth:            authSvc,
		Audit:           recorder,
		AuditReader:     auditReader,
	}, UI: ui.Options{
		Logger:          logger,
		Executor:        executor,
		Facets:          facetRegistry,
		Promoted:        promoted,
		Promotions:      promotions,
		Jobs:            jobManager,
		Catalog:         cat,
		Retention:       retentionEval,
		ArchiveBackend:  archiveBackend,
		MaxTimeRange:    int64(maxTimeRange / time.Second),
		FacetSampleSize: cfg.Facets.SegmentSampleSize,
		DataDir:         cfg.DataDir,
		RehydrationTTL:  rehydrationTTL,
		Archive:         describeArchive(cfg, archiveBackend),
		RetentionInfo: ui.RetentionInfo{
			MaxAge:              cfg.Retention.MaxAge,
			MaxSize:             cfg.Retention.MaxSize,
			ArchiveBeforeDelete: cfg.Retention.ArchiveBeforeDelete,
		},
		Auth:        authSvc,
		Audit:       recorder,
		AuditReader: auditReader,
	}})
	if err != nil {
		return err
	}
	reloader.tokenSink = srv.SetIngestTokens
	watcherTTLDays := wireRehydrationTTL(reloader, srv, uiSrv)

	importWatcher := api.NewImportWatcher(api.ImportWatcherOptions{
		DataDir: cfg.DataDir,
		Catalog: cat,
		TTLDays: watcherTTLDays,
		Logger:  logger,
		Audit:   recorder,
	})
	evictor := api.NewEvictor(api.EvictorOptions{
		Catalog:  cat,
		Executor: executor,
		Logger:   logger,
		Audit:    recorder,
	})

	httpServer := &http.Server{
		Addr:              fmt.Sprintf("%s:%d", cfg.ListenAddress, cfg.Port),
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		flusher.Run(ctx)
	}()

	// The audit writer drains its queue when ctx ends; the auth loop
	// deletes expired sessions.
	wg.Add(1)
	go func() {
		defer wg.Done()
		recorder.Run(ctx)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		authSvc.Run(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		mgr.RunSealLoop(ctx, sealInterval)
	}()
	startSoakSampler(ctx, mgr, logger)

	wg.Add(1)
	go func() {
		defer wg.Done()
		retentionEval.RunLoop(ctx, retentionInterval)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		jobManager.RunGCLoop(ctx, 0)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		importWatcher.Run(ctx, 30*time.Second)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		evictor.Run(ctx, 5*time.Minute)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		alertEval.RunLoop(ctx)
	}()

	refresher := metrics.Refresher{M: m, Catalog: cat, Facets: facetRegistry}
	wg.Add(1)
	go func() {
		defer wg.Done()
		refresher.Run(ctx, 15*time.Second)
	}()

	watchdog := metrics.NewWatchdog(metrics.WatchdogOptions{
		LiveTail:    liveTail,
		Logger:      logger,
		MemoryLimit: rt.watchdogLimit,
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		watchdog.Run(ctx)
	}()

	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer signal.Stop(hupCh)
		for {
			select {
			case <-ctx.Done():
				return
			case <-hupCh:
				reloader.ReloadFromSignal(ctx)
			}
		}
	}()

	wg.Add(1)
	httpErr := make(chan error, 1)
	go func() {
		defer wg.Done()
		ln, err := net.Listen("tcp", httpServer.Addr)
		if err != nil {
			httpErr <- err
			return
		}
		logger.Info("http server listening", "addr", ln.Addr().String())
		if err := httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErr <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-httpErr:
		cancel()
		wg.Wait()
		return fmt.Errorf("http server: %w", err)
	}

	if err := context.Cause(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Info("shutting down", "cause", err)
	} else {
		logger.Info("shutting down")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http shutdown", "err", err)
	}
	wg.Wait()
	return nil
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
	return slog.New(h)
}

// buildAlerts builds the saved-query alert evaluator from the alerts
// block (PRD §7.13). Config.Validate has already checked the values.
func buildAlerts(cfg *config.Config, cat *catalog.Catalog, executor *query.Executor, maxTimeRange time.Duration, m *metrics.Metrics, logger *slog.Logger) (*alerts.Evaluator, error) {
	parse := func(name, s string) (time.Duration, error) {
		if s == "" {
			return 0, nil
		}
		d, err := config.ParseDuration(s)
		if err != nil {
			return 0, fmt.Errorf("parsing alerts.%s: %w", name, err)
		}
		return d, nil
	}
	interval, err := parse("check_interval", cfg.Alerts.CheckInterval)
	if err != nil {
		return nil, err
	}
	webhookTimeout, err := parse("webhook_timeout", cfg.Alerts.WebhookTimeout)
	if err != nil {
		return nil, err
	}
	scriptTimeout, err := parse("script_timeout", cfg.Alerts.ScriptTimeout)
	if err != nil {
		return nil, err
	}
	return alerts.New(alerts.Options{
		Catalog:        cat,
		Counter:        executor,
		Logger:         logger,
		Interval:       interval,
		MaxConcurrent:  cfg.Alerts.MaxConcurrentChecks,
		MaxTimeRange:   maxTimeRange,
		WebhookTimeout: webhookTimeout,
		ScriptTimeout:  scriptTimeout,
		BaseURL:        cfg.Alerts.BaseURL,
		Registerer:     m.Registry,
	}), nil
}

// buildRetention parses the retention block in cfg and returns a
// ready-to-run evaluator alongside the desired loop interval. An empty
// policy still yields a valid Evaluator; RunLoop blocks until ctx ends
// without doing any work in that case.
func buildRetention(cfg *config.Config, cat *catalog.Catalog, backend archive.Backend, recorder *audit.Recorder, logger *slog.Logger) (*retention.Evaluator, time.Duration, error) {
	var maxAge time.Duration
	if cfg.Retention.MaxAge != "" {
		d, err := config.ParseDuration(cfg.Retention.MaxAge)
		if err != nil {
			return nil, 0, fmt.Errorf("parsing retention.max_age: %w", err)
		}
		maxAge = d
	}
	var maxSize int64
	if cfg.Retention.MaxSize != "" {
		n, err := config.ParseSize(cfg.Retention.MaxSize)
		if err != nil {
			return nil, 0, fmt.Errorf("parsing retention.max_size: %w", err)
		}
		maxSize = n
	}
	interval := retention.DefaultEvaluationInterval
	if cfg.Retention.EvaluationInterval != "" {
		d, err := config.ParseDuration(cfg.Retention.EvaluationInterval)
		if err != nil {
			return nil, 0, fmt.Errorf("parsing retention.evaluation_interval: %w", err)
		}
		if d > 0 {
			interval = d
		}
	}
	backendActive := backend != nil && backend.Capabilities().Name != "none"
	eval, err := retention.New(retention.Options{
		Catalog:             cat,
		MaxAge:              maxAge,
		MaxSize:             maxSize,
		ArchiveBeforeDelete: cfg.Retention.ArchiveBeforeDelete,
		BackendActive:       backendActive,
		Backend:             backend,
		Logger:              logger,
		Audit:               recorder,
	})
	if err != nil {
		return nil, 0, err
	}
	return eval, interval, nil
}

// buildArchiveBackend instantiates the configured archive backend.
// archive.backend=none returns a NoneBackend; s3 builds a real client
// using the AWS SDK. The script backend is wired in Phase 9.
func buildArchiveBackend(ctx context.Context, cfg *config.Config, logger *slog.Logger, observer archive.InvocationObserver) (archive.Backend, error) {
	switch cfg.Archive.Backend {
	case "", "none":
		return archive.NoneBackend{}, nil
	case "s3":
		loadOpts := []func(*awscfg.LoadOptions) error{}
		if cfg.Archive.S3.Region != "" {
			loadOpts = append(loadOpts, awscfg.WithRegion(cfg.Archive.S3.Region))
		}
		if cfg.Archive.S3.AccessKeyID != "" && cfg.Archive.S3.SecretAccessKey != "" {
			loadOpts = append(loadOpts, awscfg.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(cfg.Archive.S3.AccessKeyID, cfg.Archive.S3.SecretAccessKey, "")))
		}
		awsCfg, err := awscfg.LoadDefaultConfig(ctx, loadOpts...)
		if err != nil {
			return nil, fmt.Errorf("loading aws config: %w", err)
		}
		client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
			if cfg.Archive.S3.Endpoint != "" {
				o.BaseEndpoint = &cfg.Archive.S3.Endpoint
				o.UsePathStyle = true
			}
		})
		return archive.NewS3Backend(archive.S3Options{
			Client: client,
			Bucket: cfg.Archive.S3.Bucket,
			Prefix: cfg.Archive.S3.Prefix,
			Logger: logger,
		})
	case "script":
		if cfg.Archive.Script.Path == "" {
			return nil, fmt.Errorf("archive.script.path is required when archive.backend=script")
		}
		timeout := archive.DefaultScriptTimeout
		if cfg.Archive.Script.Timeout != "" {
			d, err := config.ParseDuration(cfg.Archive.Script.Timeout)
			if err != nil {
				return nil, fmt.Errorf("parsing archive.script.timeout: %w", err)
			}
			if d > 0 {
				timeout = d
			}
		}
		workDir := filepath.Join(cfg.DataDir, "script-work")
		be, err := archive.NewScriptBackend(archive.ScriptOptions{
			Path:     cfg.Archive.Script.Path,
			Timeout:  timeout,
			Env:      cfg.Archive.Script.Env,
			WorkDir:  workDir,
			Logger:   logger,
			Observer: observer,
		})
		if err != nil {
			return nil, err
		}
		probeCtx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
		defer cancel()
		if err := be.Probe(probeCtx); err != nil {
			logger.Warn("archive: script probe failed; continuing with defaults", "err", err)
		}
		return be, nil
	default:
		return nil, fmt.Errorf("unsupported archive backend %q", cfg.Archive.Backend)
	}
}

// describeArchive renders a short, human-readable summary of the active
// archive backend for display in the admin UI and top bar.
func describeArchive(cfg *config.Config, backend archive.Backend) ui.ArchiveInfo {
	kind := cfg.Archive.Backend
	if kind == "" {
		kind = "none"
	}
	info := ui.ArchiveInfo{Kind: kind}
	switch kind {
	case "s3":
		info.Detail = fmt.Sprintf("s3://%s/%s", cfg.Archive.S3.Bucket, cfg.Archive.S3.Prefix)
		info.Endpoint = cfg.Archive.S3.Endpoint
		info.Bucket = cfg.Archive.S3.Bucket
		info.Prefix = cfg.Archive.S3.Prefix
	case "script":
		info.Detail = cfg.Archive.Script.Path
		info.Path = cfg.Archive.Script.Path
		info.Timeout = cfg.Archive.Script.Timeout
	case "none":
		info.Detail = "no archive backend configured"
	}
	if backend != nil {
		_ = backend.Capabilities()
	}
	return info
}

// liveTailRef is a lazy holder for the live-tail server so the metrics
// gauge callback can be wired before the server is constructed. We
// can't take a method value on a server that doesn't exist yet.
type liveTailRef struct {
	mu sync.Mutex
	s  *ws.Server
}

func (r *liveTailRef) set(s *ws.Server) {
	r.mu.Lock()
	r.s = s
	r.mu.Unlock()
}

func (r *liveTailRef) clientCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.s == nil {
		return 0
	}
	return r.s.ClientCount()
}

// wireRehydrationTTL connects rehydration.ttl_days reloads (#156) to the
// API and UI servers, and returns the getter the import watcher reads
// the current value through.
func wireRehydrationTTL(r *reloader, apiSrv *api.Server, uiSrv *ui.Server) func() int {
	r.rehydrationSinks = []func(int){apiSrv.SetRehydrationTTLDays, uiSrv.SetRehydrationTTLDays}
	return apiSrv.RehydrationTTLDays
}

// reloader implements PRD §13.20's POST /api/admin/reload as well as
// the SIGHUP handler (PRD §7.11.2, §8.4). Only fields tagged
// reloadable:"true" are allowed to differ; non-reloadable diffs cause
// the reload to fail with 422 (field_not_reloadable).
type reloader struct {
	mu        sync.Mutex
	path      string
	current   *config.Config
	facets    *facets.Registry
	logger    *slog.Logger
	tokenSink func(map[string][]string)
	// promotions re-merges UI promotions with the new config list.
	promotions *promote.Registry
	// audit gets the new audit.retention and records SIGHUP reloads
	// (#157).
	audit *audit.Recorder
	// rehydrationSinks get the new default rehydration time limit in
	// days (#156).
	rehydrationSinks []func(int)
	// limits are the limits derived at startup; a reload checks them
	// against the host as detected then (#192).
	limits     limits.Result
	detectHost func() limits.Host
	metrics    *metrics.Metrics
	// recordAudit replaces audit.Record when set (tests).
	recordAudit func(context.Context, audit.Event)
}

func newReloader(path string, current *config.Config, fr *facets.Registry, logger *slog.Logger) *reloader {
	return &reloader{path: path, current: current, facets: fr, logger: logger}
}

type reloadResponse struct {
	Reloaded      bool     `json:"reloaded"`
	ChangedFields []string `json:"changed_fields"`
	Warnings      []string `json:"warnings"`
}

type reloadErrResponse struct {
	Error reloadErrBody `json:"error"`
}

type reloadErrBody struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

// HandleReload is bound to POST /api/admin/reload (§13.20). On success
// returns 200 with the changed-fields list; on non-reloadable diff
// returns 422 with code=field_not_reloadable.
func (r *reloader) HandleReload(w http.ResponseWriter, req *http.Request) {
	changed, warnings, err := r.Reload(req.Context())
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		if viol, ok := err.(*reloadViolation); ok {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_ = json.NewEncoder(w).Encode(reloadErrResponse{Error: reloadErrBody{
				Code:    "field_not_reloadable",
				Message: "configuration contains non-reloadable changes",
				Details: map[string]any{"fields": viol.fields},
			}})
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(reloadErrResponse{Error: reloadErrBody{
			Code:    "internal_error",
			Message: err.Error(),
		}})
		return
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(reloadResponse{
		Reloaded:      true,
		ChangedFields: changed,
		Warnings:      warnings,
	})
}

// Reload reads the on-disk config, validates reloadability, and applies
// the changes that we can hot-swap. The current implementation reloads
// the facet registry (the most operator-visible reloadable surface);
// other reloadable values are accepted and recorded but applied lazily
// the next time their reader looks them up. It also checks the limits
// against the host as detected now (#192) and returns the warnings.
func (r *reloader) Reload(ctx context.Context) ([]string, []string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	next, err := config.Load(r.path)
	if err != nil {
		return nil, nil, err
	}
	viol := r.current.Reloadable(next)
	if len(viol) > 0 {
		return nil, nil, &reloadViolation{fields: viol}
	}
	changed := diffFieldNames(r.current, next)
	if r.facets != nil {
		if err := r.facets.Load(ctx, next); err != nil {
			return nil, nil, fmt.Errorf("reloading facets: %w", err)
		}
		for _, warn := range r.facets.Warnings() {
			r.logger.Warn("facet registry warning", "msg", warn)
		}
	}
	if r.tokenSink != nil {
		r.tokenSink(buildTokenMap(next))
	}
	if r.promotions != nil {
		r.promotions.Apply(next.Promoted())
	}
	r.audit.SetRetention(next.Audit.RetentionDuration())
	for _, set := range r.rehydrationSinks {
		set(rehydration.DefaultDays(next.Rehydration.TTLDays))
	}
	warnings := r.recheckLimits()
	r.logger.Info("config reload applied", "changed_fields", changed)
	r.current = next
	return changed, warnings, nil
}

// recheckLimits checks the startup limits against the host as detected
// now, logs the result and returns the warnings (never nil).
func (r *reloader) recheckLimits() []string {
	warnings := []string{}
	if r.detectHost == nil {
		return warnings
	}
	host := r.detectHost()
	if r.metrics != nil {
		r.metrics.SetHost(host)
	}
	w, infos := limits.Recheck(r.limits, host)
	for _, s := range infos {
		r.logger.Info(s)
	}
	for _, s := range w {
		r.logger.Warn(s)
	}
	return append(warnings, w...)
}

// buildTokenMap projects the source-list config into the per-source
// token map the API server's auth checker consumes. Sources without
// any tokens are omitted so the checker treats them as unauthenticated.
func buildTokenMap(cfg *config.Config) map[string][]string {
	if cfg == nil || len(cfg.Sources) == 0 {
		return nil
	}
	out := make(map[string][]string, len(cfg.Sources))
	for _, src := range cfg.Sources {
		if len(src.IngestTokens) == 0 {
			continue
		}
		tokens := make([]string, len(src.IngestTokens))
		copy(tokens, src.IngestTokens)
		out[src.Name] = tokens
	}
	return out
}

type reloadViolation struct {
	fields []string
}

func (v *reloadViolation) Error() string {
	return fmt.Sprintf("non-reloadable fields: %v", v.fields)
}

// diffFieldNames is a thin reflective walker that returns the dotted
// paths of differing fields between two configs. Used to populate the
// changed_fields response — Reloadable already vets non-reloadable
// diffs, so anything reported here is by definition reloadable.
func diffFieldNames(a, b *config.Config) []string {
	var out []string
	walkDiff(reflect.ValueOf(a).Elem(), reflect.ValueOf(b).Elem(), "", &out)
	return out
}

func walkDiff(a, b reflect.Value, prefix string, out *[]string) {
	t := a.Type()
	for i := 0; i < a.NumField(); i++ {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		name := strings.Split(field.Tag.Get("yaml"), ",")[0]
		if name == "" || name == "-" {
			continue
		}
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}
		av := a.Field(i)
		bv := b.Field(i)
		if av.Kind() == reflect.Struct && field.Tag.Get("reloadable") == "" {
			walkDiff(av, bv, path, out)
			continue
		}
		if !reflect.DeepEqual(av.Interface(), bv.Interface()) {
			*out = append(*out, path)
		}
	}
}

// runGenToken implements the `logpond gen-token` subcommand. It prints
// a single `lpk_live_<32 base64-url chars>` token to stdout. Operators
// paste the value into `sources[].ingest_tokens` or a
// `LOGPOND_INGEST_TOKEN__<source>` env var (PRD §7.1.5).
func runGenToken(args []string) error {
	fs := flag.NewFlagSet("gen-token", flag.ContinueOnError)
	prefix := fs.String("prefix", "lpk_live_", "prefix prepended to the random suffix")
	bytesN := fs.Int("bytes", 24, "raw random bytes before base64-url encoding (32 chars encoded from 24 bytes)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *bytesN <= 0 {
		return fmt.Errorf("gen-token: -bytes must be > 0")
	}
	buf := make([]byte, *bytesN)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Errorf("gen-token: reading random bytes: %w", err)
	}
	fmt.Println(*prefix + base64.RawURLEncoding.EncodeToString(buf))
	return nil
}

// ReloadFromSignal is the SIGHUP path: it reloads and records a
// config.reload event as system (#157; the HTTP path is recorded by the
// request middleware).
func (r *reloader) ReloadFromSignal(ctx context.Context) {
	sys := audit.System
	ev := audit.Event{Actor: &sys, Action: "config.reload", Request: "SIGHUP", Target: audit.Target{Type: "setting", Name: "config"}}
	changed, warnings, err := r.Reload(ctx)
	if err != nil {
		r.logger.Warn("SIGHUP reload failed", "err", err)
		ev.Outcome = audit.OutcomeFailure
		ev.Details = map[string]any{"error": err.Error()}
		if viol, ok := err.(*reloadViolation); ok {
			ev.Code = "field_not_reloadable"
			ev.Details = map[string]any{"fields": viol.fields}
		}
	} else {
		r.logger.Info("SIGHUP reload applied", "changed_fields", changed)
		ev.Details = map[string]any{"changed_fields": changed}
		if len(warnings) > 0 {
			ev.Details["warnings"] = warnings
		}
	}
	if r.recordAudit != nil {
		r.recordAudit(ctx, ev)
		return
	}
	r.audit.Record(ctx, ev)
}

// routerDeps is what newRouter needs: the API and UI options.
type routerDeps struct {
	API api.Options
	UI  ui.Options
}

// newRouter builds the API server, registers the UI routes on its
// router and adds the HTML live-tail stream. main and the route
// coverage test (auth_routes_test.go) both use it, so the test sees
// every route main serves.
func newRouter(d routerDeps) (*api.Server, *ui.Server, error) {
	srv := api.New(d.API)
	uiSrv, err := ui.New(d.UI)
	if err != nil {
		return nil, nil, fmt.Errorf("configuring ui: %w", err)
	}
	uiSrv.Register(srv.Router())
	// A second WebSocket server emits HTML oob-swap fragments for the
	// /ui/query/stream live tail view. /api/query/stream stays JSON for
	// the programmatic API contract (PRD §13.7).
	htmlTail := ws.New(ws.Options{
		Fanout:   d.API.Fanout,
		Logger:   d.API.Logger,
		Renderer: uiSrv.NewHTMLStreamRenderer(),
		Promoted: d.API.Promoted,
	})
	srv.Router().Get("/ui/query/stream", htmlTail.Handle)
	return srv, uiSrv, nil
}

// warnAuth logs the startup warnings for sign-in (#157): auth off, a
// plain-HTTP cookie, and wide trusted_proxies entries with proxy-header
// sign-in.
func warnAuth(cfg *config.Config, logger *slog.Logger) {
	a := cfg.Auth
	if !a.Enabled {
		logger.Warn("auth: sign-in is off; anyone who can reach the UI or API can change settings and delete data (set auth.enabled)")
		return
	}
	if a.Session.SecureCookie == "never" {
		logger.Warn("auth: auth.session.secure_cookie is never; the session cookie is sent over plain HTTP")
	}
	if a.Session.SecureCookie == "auto" && a.Proxy.TrustedProxiesExplicit && len(a.Proxy.TrustedProxies) == 0 {
		logger.Warn("auth: auth.proxy.trusted_proxies is empty, so behind a TLS-terminating proxy the session cookie will not be Secure; set trusted_proxies to the proxy's address or auth.session.secure_cookie to always")
	}
	if a.Proxy.UserHeader != "" {
		if wide := a.Proxy.WideTrustedEntries(); len(wide) > 0 {
			logger.Warn("auth: proxy-header sign-in trusts whole ranges; any host in them can claim any user",
				"user_header", a.Proxy.UserHeader, "entries", wide)
		}
	}
}
