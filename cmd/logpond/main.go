package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"slices"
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
	"github.com/dokku/logpond/internal/datadirlock"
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
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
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

// configPathFromEnv is the config file's path: $LOGPOND_CONFIG, or
// /etc/logpond/config.yaml.
func configPathFromEnv() string {
	if p := os.Getenv("LOGPOND_CONFIG"); p != "" {
		return p
	}
	return "/etc/logpond/config.yaml"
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
		case "seal":
			return runSeal(os.Args[2:], os.Stdin, os.Stdout, os.Stderr)
		}
	}

	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("logpond", version)
		return nil
	}

	configPath := configPathFromEnv()
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	logger, logLevel := newLogger(os.Stdout, cfg.LogLevel)
	slog.SetDefault(logger)

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return fmt.Errorf("ensuring data_dir %s: %w", cfg.DataDir, err)
	}

	// A config the secret rule can't walk is logged as null, never
	// unredacted (#202).
	startAttrs := []any{
		"version", version,
		"config_path", configPath,
		"data_dir", cfg.DataDir,
		"listen", listenAddr(cfg.ListenAddress, cfg.Port),
	}
	if redacted, err := cfg.Redacted(); err != nil {
		startAttrs = append(startAttrs, "config", nil, "config_redaction_error", err.Error())
	} else {
		redactedJSON, _ := json.Marshal(redacted)
		startAttrs = append(startAttrs, "config", json.RawMessage(redactedJSON))
	}
	logger.Info("logpond starting", startAttrs...)
	// What the allocator constructors did before main (#104, #362,
	// #370): false means the operator's own setting, or a platform
	// without them.
	logger.Info("allocators",
		"jemalloc_conf_defaulted", duckdb.AllocatorConfDefaulted(),
		"glibc_mmap_threshold_defaulted", duckdb.MmapThresholdDefaulted(),
		"glibc_arena_max_defaulted", duckdb.ArenaMaxDefaulted())

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	// #197: SIGHUP is caught from here on, so one that arrives during
	// startup waits for the reload loop instead of ending the process.
	hupCh := notifySIGHUP()
	defer signal.Stop(hupCh)

	// #234: one process per data directory. A second one waits here,
	// before it touches the catalog, the segments or the journal, until
	// the first has stopped. The release is deferred first so it runs
	// last, after the journal, the segments and the catalog are closed.
	dirLock, err := datadirlock.Acquire(ctx, cfg.DataDir, datadirlock.Options{Logger: logger, Version: version})
	if err != nil {
		if ctx.Err() != nil {
			logger.Info("stopped while waiting for the data directory lock")
			return nil
		}
		return fmt.Errorf("locking data_dir %s: %w", cfg.DataDir, err)
	}
	defer func() {
		if err := dirLock.Release(); err != nil {
			logger.Warn("releasing the data directory lock failed", "err", err)
		}
	}()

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
	// Only a warning pass (#321): a failure is logged, the marker stays
	// unwritten and the next start checks again.
	if err := checkFreeText(ctx, cat, logger, time.Now()); err != nil {
		logger.Warn("could not check saved queries' free text; will check again on the next start", "err", err)
	}
	// The same for #143's change to free text.
	if err := checkBodySplit(ctx, cat, logger, time.Now()); err != nil {
		logger.Warn("could not check saved queries' free text for quotes and backslashes; will check again on the next start", "err", err)
	}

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

	// #159: each source's extractor is built from its config and the
	// rules saved from the Sources tab.
	extractionReg := extraction.NewRegistry(cat, logger)
	if err := extractionReg.Load(ctx, cfg); err != nil {
		return fmt.Errorf("loading source extraction rules: %w", err)
	}
	extractors := extractionReg.Extractors()
	// #160: config, env and UI ingest tokens, and each one's last use.
	ingestTokens := ingesttoken.NewRegistry(cat, logger, nil)
	if err := ingestTokens.Load(ctx, cfg, extractors); err != nil {
		return fmt.Errorf("loading ingest tokens: %w", err)
	}
	// The last flush of last-used times. Registered after the catalog
	// opens, so it runs before cat.Close on every return, and after
	// httpServer.Shutdown on the normal path, once the last requests are
	// done. Defers registered later run before it.
	defer func() {
		fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := ingestTokens.Flush(fctx); err != nil {
			logger.Warn("writing ingest token last-used times at shutdown", "err", err)
		}
	}()

	window, err := config.ParseDuration(cfg.SegmentWindow)
	if err != nil {
		return fmt.Errorf("parsing segment_window: %w", err)
	}
	// #231: fill the window of rows from before migration v9 before
	// recovery or any retention pass reads them.
	if err := backfillWindows(ctx, cat, window, logger); err != nil {
		if ctx.Err() != nil {
			logger.Info("stopped while filling segment windows")
			return nil
		}
		return err
	}
	pruneSegmentCounts(ctx, cat, logger)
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
	// #144: free disk space. The retention pass a delayed seal runs is
	// set once retention is built, before the seal loop starts.
	diskMon, err := buildDiskMonitor(cfg, lim, window, m, logger)
	if err != nil {
		return fmt.Errorf("configuring the disk monitor: %w", err)
	}
	var retentionEval *retention.Evaluator
	segOpts := segments.Options{
		DataDir:      cfg.DataDir,
		Window:       window,
		SealGrace:    sealInterval,
		Catalog:      cat,
		Logger:       logger,
		Promoted:     promoted,
		SealObserver: metrics.SealObserver{M: m},
		// #141: the threads each seal's copy ran on, and its fallbacks.
		SealCopyObserver: m,
		// #209: reads of sealing segments.
		SealingReadObserver: m,
		// #204: background checkpoints of the open segments.
		CheckpointObserver: metrics.CheckpointObserver{M: m},
		Disk:               diskMon,
		DiskObserver:       m,
		ClockObserver:      m,
		RetentionPass: func(ctx context.Context) error {
			if retentionEval == nil {
				return nil
			}
			return retentionEval.RunScheduled(ctx)
		},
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

	if diskMon != nil {
		diskMon.SetSegments(mgr)
	}
	// #141: the seal backlog, read at scrape time.
	m.SetSealBacklog(func() (int, time.Duration) { return mgr.SealBacklog(time.Now()) })

	m.SetSegmentsUnopened(func() int { return len(mgr.Unopened()) }) // #443

	rec, err := mgr.Recover(ctx)
	if err != nil {
		return fmt.Errorf("recovering segments: %w", err)
	}
	logger.Info("segment recovery complete",
		"active_registered", len(rec.ActiveRegistered),
		"sealed_registered", len(rec.SealedRegistered),
		"lost_marked", len(rec.LostMarked),
		"queued", len(rec.Queued),
		"tombstones", len(rec.Tombstones),
		"deferred", rec.Deferred,
		"open_pending", len(rec.OpenPending),
		"needing_memory", len(rec.Unopened),
		"waiting_for_memory", len(rec.Waiting),
	)

	fanout := ingest.NewFanout()
	batch := flushBatch(lim)
	flusher := newIngestFlusher(buf, mgr, fanout, m, logger, batch)
	// #326: events the segment refuses for good are set aside here so
	// the rest of their batch is stored.
	flusher.SetDeadLetter(newDeadLetter(cfg.DataDir, m, logger))
	// #166: events a stop could not store are in the journal; they are
	// held now, before ingest is served, and stored before anything new.
	journal, err := ingest.OpenJournal(ingest.JournalOptions{
		Dir:             filepath.Join(cfg.DataDir, "ingest-journal"),
		RingBufferBytes: lim.RingBuffer.Bytes,
		ChunkEvents:     batch.Events,
		ChunkBytes:      batch.Bytes,
		Logger:          logger,
		Observer:        metrics.JournalObserver{M: m},
	})
	if err != nil {
		logger.Error("opening the ingest journal failed; events that cannot be stored at a stop will be dropped", "err", err)
		journal = nil
	} else {
		defer func() { _ = journal.Close() }()
		flusher.SetJournal(journal)
	}
	// #310: one Limits for the JSON and HTML tail servers, so
	// live_tail.max_clients caps both together and a reload changes both.
	liveTailLimits := newLiveTailLimits(cfg)
	liveTail := ws.New(ws.Options{Fanout: fanout, Logger: logger, Promoted: promoted, Limits: liveTailLimits})
	liveTailRef.set(liveTail)

	maxTimeRange, err := config.ParseDuration(cfg.Query.MaxTimeRange)
	if err != nil {
		return fmt.Errorf("parsing query.max_time_range: %w", err)
	}
	maxTermSortRange, err := config.ParseDuration(cfg.Query.MaxTermSortRange)
	if err != nil {
		return fmt.Errorf("parsing query.max_term_sort_range: %w", err)
	}
	executor := query.NewExecutor(cat, mgr, logger)
	defer executor.Close()
	executor.SetPromoted(promoted)
	executor.SetHistogramObserver(metrics.HistogramObserver{M: m})
	extractSampler := newExtractSampler(executor, maxTimeRange, m)
	extractSampler.logger = logger
	// #173: every sealed-segment read takes its memory from one pool of
	// memory_limits.sealed_reads, and spills under data_dir/query-tmp.
	if err := executor.SetSealedReads(sealedReadOptions(cfg, lim, diskMon, m)); err != nil {
		return err
	}
	logger.Info("sealed reads ready", "limit_bytes", lim.SealedReads.Bytes, "source", lim.SealedReads.Source,
		"threads", limits.SealedReaderThreads(lim.SealedReads.Bytes, lim.Load.EventSize, lim.Host.CPUs))
	// #209: a sealing segment's reads take their memory and spill from
	// the same pool. Set before the seal loop starts.
	if executor.SealedReadLimit() > 0 {
		mgr.SetSealingReads(sealingGate{e: executor})
	}

	facetRegistry := facets.New(facets.Options{Catalog: cat, Logger: logger})
	if err := facetRegistry.Load(ctx, cfg); err != nil {
		return fmt.Errorf("loading facets: %w", err)
	}
	for _, warn := range facetRegistry.Warnings() {
		logger.Warn("facet registry warning", "msg", warn)
	}

	// #207: one script lock for every script backend, including the ones
	// a reload builds, and a live holder a reload can swap.
	scriptLock := archive.NewInvocationLock()
	scriptObserver := metrics.ScriptInvocationObserver{M: m}
	builtBackend, err := buildArchiveBackend(ctx, cfg, logger, scriptObserver, scriptLock)
	if err != nil {
		return fmt.Errorf("configuring archive backend: %w", err)
	}
	if err := probeScriptAtStartup(ctx, cfg, builtBackend, logger); err != nil {
		return fmt.Errorf("configuring archive backend: %w", err)
	}
	archiveBackend := archive.NewLive(builtBackend)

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
	authSvc, err := auth.New(ctx, auth.Options{Config: cfg.Auth, ListenAddress: cfg.ListenAddress, Catalog: cat, Audit: recorder, Logger: logger, Failures: m.AuthFailuresTotal})
	if err != nil {
		return fmt.Errorf("configuring auth: %w", err)
	}
	if err := authSvc.Bootstrap(ctx); err != nil {
		return fmt.Errorf("bootstrap admin: %w", err)
	}
	warnAuth(cfg, logger)

	var retentionMgr *retention.Manager
	retentionMgr, retentionEval, err = buildRetention(ctx, cfg, configPath, cat, archiveBackend, recorder, logger)
	if err != nil {
		return fmt.Errorf("configuring retention: %w", err)
	}
	retentionEval.SetHold(executor.HoldForRemoval)
	logRetentionStartup(retentionMgr, logger)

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
	reloader.runCtx = ctx
	reloader.logLevel = logLevel

	healthCheck := func(ctx context.Context) error {
		if cat == nil {
			return fmt.Errorf("catalog not initialized")
		}
		if err := cat.DB().PingContext(ctx); err != nil {
			// The cause can name files, and /healthz needs no sign-in.
			logger.Error("health check: catalog unreachable", "err", err)
			return errors.New("catalog unreachable")
		}
		// A full disk first: held events then fill the buffer too.
		if reason := diskMon.HealthReason(); reason != "" {
			return errors.New(reason)
		}
		if buf != nil && buf.FillRatio() >= 1.0 {
			if n := journal.Pending(); n > 0 {
				return fmt.Errorf("ingest ring buffer full: replaying %d journalled events", n)
			}
			return fmt.Errorf("ingest ring buffer full")
		}
		return nil
	}

	srv, uiSrv, err := newRouter(routerDeps{API: api.Options{
		Logger:           logger,
		Buffer:           buf,
		Inflight:         inflight,
		Metrics:          m,
		Extractors:       extractors,
		Executor:         executor,
		Facets:           facetRegistry,
		Promoted:         promoted,
		Promotions:       promotions,
		Retention:        retentionEval,
		RetentionPolicy:  retentionMgr,
		Catalog:          cat,
		ArchiveBackend:   archiveBackend,
		Jobs:             jobManager,
		MaxTimeRange:     maxTimeRange,
		MaxTermSortRange: maxTermSortRange,
		FacetSampleSize:  cfg.Facets.SegmentSampleSize,
		DataDir:          cfg.DataDir,
		RehydrationTTL:   rehydrationTTL,
		SegmentWindow:    window,
		Fanout:           fanout,
		LiveTail:         http.HandlerFunc(liveTail.Handle),
		HealthCheck:      healthCheck,
		Disk:             diskMon,
		Reload:           reloader.HandleReload,
		StartTime:        startTime,
		Version:          version,
		IngestAuth:       ingestTokens.Published(),
		IngestTokens:     ingestTokens,
		Extraction:       extractionReg,
		ExtractSampler:   extractSampler,
		Alerts:           alertEval,
		Auth:             authSvc,
		Audit:            recorder,
		AuditReader:      auditReader,
		Config:           cfg,
		Limits:           &lim,
		Sealer:           mgr,
	}, UI: ui.Options{
		Logger:           logger,
		Executor:         executor,
		Facets:           facetRegistry,
		Promoted:         promoted,
		Promotions:       promotions,
		Jobs:             jobManager,
		Catalog:          cat,
		Retention:        retentionEval,
		RetentionPolicy:  retentionMgr,
		ArchiveBackend:   archiveBackend,
		MaxTimeRange:     int64(maxTimeRange / time.Second),
		MaxTermSortRange: maxTermSortRange,
		FacetSampleSize:  cfg.Facets.SegmentSampleSize,
		DataDir:          cfg.DataDir,
		RehydrationTTL:   rehydrationTTL,
		SegmentWindow:    window,
		Archive:          describeArchive(cfg, builtBackend),
		Auth:             authSvc,
		Audit:            recorder,
		AuditReader:      auditReader,
		Disk:             diskMon,
		IngestTokens:     ingestTokens,
		Extraction:       extractionReg,
		ExtractSampler:   extractSampler,
	}, LiveTailLimits: liveTailLimits})
	if err != nil {
		return err
	}
	ingestTokens.SetSink(srv.SetSources)
	ingestTokens.SetAudit(recorder.Record)
	// A reload and a rules save both go through the extraction registry,
	// which rebuilds the extractors and hands them to the ingest token
	// registry: extractors and tokens are still published in one swap.
	extractionReg.SetPublish(ingestTokens.ApplyConfig)
	reloader.sourceSink = extractionReg.ApplyConfig
	reloader.liveTail = liveTailLimits
	wireConfig(reloader, srv)
	watcherTTLDays := wireRehydrationTTL(reloader, srv, uiSrv)
	reloader.retention = retentionMgr
	wireArchive(reloader, archiveBackend, scriptLock, scriptObserver, uiSrv)

	importWatcher := api.NewImportWatcher(api.ImportWatcherOptions{
		DataDir:       cfg.DataDir,
		Catalog:       cat,
		TTLDays:       watcherTTLDays,
		SegmentWindow: window,
		Logger:        logger,
		Audit:         recorder,
		Disk:          diskMon,
	})
	evictor := api.NewEvictor(api.EvictorOptions{
		Catalog:  cat,
		Executor: executor,
		Logger:   logger,
		Audit:    recorder,
	})

	httpServer := &http.Server{
		Addr:              listenAddr(cfg.ListenAddress, cfg.Port),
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
	if diskMon != nil {
		// Free space coming back retries delayed seals and held events
		// at once.
		diskMon.OnSpaceFreed(mgr.Kick)
		diskMon.OnSpaceFreed(flusher.Wake)
		wg.Add(1)
		go func() {
			defer wg.Done()
			diskMon.Run(ctx)
		}()
	}
	startSoakSampler(ctx, mgr, logger)
	startSoakPprof(logger)

	wg.Add(1)
	go func() {
		defer wg.Done()
		retentionEval.RunLoop(ctx)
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
		ingestTokens.Run(ctx)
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

	// Every reload sink must be wired before this; a SIGHUP queued
	// during startup is handled as soon as the loop starts.
	watchSIGHUP(ctx, &wg, hupCh, reloader)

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
		// A no-op outside soak builds (#228).
		ln = soakTraceRequests(httpServer, ln, logger)
		if err := httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErr <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-httpErr:
		cancel()
		wg.Wait()
		reloader.probes.Wait()
		return fmt.Errorf("http server: %w", err)
	}

	if err := context.Cause(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Info("shutting down", "cause", err)
	} else {
		logger.Info("shutting down")
	}

	shutdownHTTP(httpServer, recorder, logger)
	wg.Wait()
	// What a busy catalog kept the earlier flushes from writing, and what
	// came from requests that outlived the server's 5 seconds.
	recorder.FlushAtStop()
	// A script probe started by a reload (#207) ends with the run
	// context; wait for its script to stop before returning.
	reloader.probes.Wait()
	return nil
}

// shutdownHTTP stops the HTTP server and then writes the audit events that
// are still held. recorder.Run writes them too when the stop signal
// arrives, but the server finishes its last requests after that (#423).
func shutdownHTTP(srv *http.Server, recorder *audit.Recorder, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Warn("http shutdown", "err", err)
	}
	recorder.FlushAtStop()
}

// segmentFlusher is the part of the segment manager the flusher writes
// through.
type segmentFlusher interface {
	Flush(ctx context.Context, events []ingest.Event) error
}

// newIngestFlusher builds the flusher that drains the ring buffer into
// the segment manager: stored events go to live tail, what a flush
// could not store is held and retried (#165), and each drain is capped
// by batch (#381).
func newIngestFlusher(buf *ingest.Buffer, mgr segmentFlusher, fanout *ingest.Fanout, m *metrics.Metrics, logger *slog.Logger, batch limits.FlushBatch) *ingest.Flusher {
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
	flusher.SetBatch(batch.Events, batch.Bytes)
	flusher.OnDrop(func(events []ingest.Event, _ error) {
		m.IngestEventsDroppedTotal.Add(float64(len(events)))
	})
	flusher.OnDeadLetter(func(reason string, n int) {
		m.IngestEventsDeadletteredTotal.WithLabelValues(reason).Add(float64(n))
	})
	flusher.OnQuarantine(func(n int) {
		m.IngestQuarantinedEvents.Set(float64(n))
	})
	flusher.OnRepeatSetAside(func(n int) {
		m.IngestEventsDeadletteredRepeatsTotal.Add(float64(n))
	})
	return flusher
}

// newDeadLetter opens <data_dir>/ingest-deadletter (#326).
func newDeadLetter(dataDir string, m *metrics.Metrics, logger *slog.Logger) *ingest.DeadLetter {
	return ingest.OpenDeadLetter(ingest.DeadLetterOptions{
		Dir:     filepath.Join(dataDir, "ingest-deadletter"),
		Logger:  logger,
		OnBytes: func(n int64) { m.IngestDeadletterBytes.Set(float64(n)) },
	})
}

// newLogger builds the process's one JSON handler on w. Its level is a
// LevelVar, so a reload can change it for every logger derived from
// this one, slog.Default included (#257).
func newLogger(w io.Writer, level string) (*slog.Logger, *slog.LevelVar) {
	lv := new(slog.LevelVar)
	// The config is validated, so an error here can't happen; info is
	// the fallback all the same.
	lvl, _ := config.ParseLogLevel(level)
	lv.Set(lvl)
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lv})
	return slog.New(h), lv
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

// retentionPolicy parses the retention block in cfg (#207: at startup
// and on every reload).
func retentionPolicy(cfg *config.Config) (retention.Policy, error) {
	var p retention.Policy
	if cfg.Retention.MaxAge != "" {
		d, err := config.ParseDuration(cfg.Retention.MaxAge)
		if err != nil {
			return p, fmt.Errorf("parsing retention.max_age: %w", err)
		}
		p.MaxAge = d
	}
	if cfg.Retention.MaxSize != "" {
		n, err := config.ParseSize(cfg.Retention.MaxSize)
		if err != nil {
			return p, fmt.Errorf("parsing retention.max_size: %w", err)
		}
		p.MaxSize = n
	}
	p.Interval = retention.DefaultEvaluationInterval
	if cfg.Retention.EvaluationInterval != "" {
		d, err := config.ParseDuration(cfg.Retention.EvaluationInterval)
		if err != nil {
			return p, fmt.Errorf("parsing retention.evaluation_interval: %w", err)
		}
		if d > 0 {
			p.Interval = d
		}
	}
	p.ArchiveBeforeDelete = cfg.Retention.ArchiveBeforeDelete
	return p, nil
}

// retentionLayer is the config side of the retention policy (#158):
// the three values the Admin page can also set, where config set each,
// and the interval. path is the config file, shown on the Admin page
// when it exists.
//
// A Config not built by Load (tests) carries no sources, so a value
// that can only be explicit counts as set by the file: a non-empty
// limit, and archive_before_delete false, whose default is true.
func retentionLayer(cfg *config.Config, path string) (retention.ConfigLayer, error) {
	p, err := retentionPolicy(cfg)
	if err != nil {
		return retention.ConfigLayer{}, err
	}
	source := func(src string, explicit bool) retention.Source {
		if src == "" && explicit {
			return retention.SourceFile
		}
		return retention.Source(src)
	}
	l := retention.ConfigLayer{
		MaxAge:                    cfg.Retention.MaxAge,
		MaxSize:                   cfg.Retention.MaxSize,
		ArchiveBeforeDelete:       cfg.Retention.ArchiveBeforeDelete,
		MaxAgeSource:              source(cfg.Retention.MaxAgeSource, cfg.Retention.MaxAge != ""),
		MaxSizeSource:             source(cfg.Retention.MaxSizeSource, cfg.Retention.MaxSize != ""),
		ArchiveBeforeDeleteSource: source(cfg.Retention.ArchiveBeforeDeleteSource, !cfg.Retention.ArchiveBeforeDelete),
		Interval:                  p.Interval,
	}
	if path != "" {
		if _, err := os.Stat(path); err == nil {
			l.Path = path
		}
	}
	return l, nil
}

// buildRetention merges the retention block in cfg with the values
// stored from the Admin page (#158) and returns the manager of that
// merge and a ready-to-run evaluator. An empty policy still yields a
// valid Evaluator; RunLoop waits for a policy (set by a reload or a
// save) in that case.
func buildRetention(ctx context.Context, cfg *config.Config, path string, cat *catalog.Catalog, backend archive.Backend, recorder *audit.Recorder, logger *slog.Logger) (*retention.Manager, *retention.Evaluator, error) {
	layer, err := retentionLayer(cfg, path)
	if err != nil {
		return nil, nil, err
	}
	backendActive := backend != nil && backend.Capabilities().Name != "none"
	return retention.BuildManager(ctx, retention.ManagerOptions{Catalog: cat, Config: layer}, retention.Options{
		BackendActive: backendActive,
		Backend:       backend,
		Logger:        logger,
		Audit:         recorder,
	})
}

// logRetentionStartup logs the effective retention policy with each
// field's source, and its startup warnings (#158): a stored value that
// is invalid or that config overrides, and a policy with no limit
// while an archive backend waits for one.
func logRetentionStartup(mgr *retention.Manager, logger *slog.Logger) {
	info, warnings := mgr.StartupLines()
	logger.Info(info)
	for _, w := range warnings {
		logger.Warn(w)
	}
}

// wireArchive lets reloads rebuild the archive backend (#207) with the
// shared script lock and swap it into live.
func wireArchive(r *reloader, live *archive.Live, lock *archive.InvocationLock, observer archive.InvocationObserver, uiSrv *ui.Server) {
	r.archive = live
	r.scriptLock = lock
	r.archiveObserver = observer
	r.archiveInfoSink = uiSrv.SetArchiveInfo
}

// scriptTimeout is archive.script.timeout, or the default.
func scriptTimeout(cfg *config.Config) (time.Duration, error) {
	timeout := archive.DefaultScriptTimeout
	if cfg.Archive.Script.Timeout != "" {
		d, err := config.ParseDuration(cfg.Archive.Script.Timeout)
		if err != nil {
			return 0, fmt.Errorf("parsing archive.script.timeout: %w", err)
		}
		if d > 0 {
			timeout = d
		}
	}
	return timeout, nil
}

// prober is the script backend's capability probe.
type prober interface {
	Probe(ctx context.Context) error
}

// probeScriptAtStartup probes a script backend before Logpond serves
// requests, bounded by the script timeout plus 30s.
func probeScriptAtStartup(ctx context.Context, cfg *config.Config, be archive.Backend, logger *slog.Logger) error {
	if _, ok := be.(prober); !ok {
		return nil
	}
	timeout, err := scriptTimeout(cfg)
	if err != nil {
		return err
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
	defer cancel()
	probeScript(probeCtx, be, logger)
	return nil
}

// probeScript runs a script backend's --probe and logs what it learned.
// A probe whose context ends first changes nothing and says so.
func probeScript(ctx context.Context, be archive.Backend, logger *slog.Logger) {
	p, ok := be.(prober)
	if !ok {
		return
	}
	_ = p.Probe(ctx)
	if ctx.Err() != nil {
		logger.Info("archive: script probe cancelled")
		return
	}
	d := be.CapabilityDetail()
	logger.Info("archive: script probe finished", "archive", d.Archive, "retrieve", d.Retrieve, "verify", d.Verify)
}

// buildArchiveBackend instantiates the configured archive backend.
// archive.backend=none returns a NoneBackend; s3 builds a real client
// using the AWS SDK. The script backend is wired in Phase 9.
//
// A script backend shares lock with every other script backend (#207) and
// is returned unprobed: building one makes no network call and runs no
// script, so a reload can build one without side effects.
func buildArchiveBackend(ctx context.Context, cfg *config.Config, logger *slog.Logger, observer archive.InvocationObserver, lock *archive.InvocationLock) (archive.Backend, error) {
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
		timeout, err := scriptTimeout(cfg)
		if err != nil {
			return nil, err
		}
		workDir := filepath.Join(cfg.DataDir, "script-work")
		return archive.NewScriptBackend(archive.ScriptOptions{
			Path:           cfg.Archive.Script.Path,
			Timeout:        timeout,
			Env:            cfg.Archive.Script.Env,
			WorkDir:        workDir,
			Logger:         logger,
			Observer:       observer,
			InvocationLock: lock,
		})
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
		// Credentials hidden, as in GET /api/admin/config (#258).
		info.Endpoint = config.RedactURL(cfg.Archive.S3.Endpoint)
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

// newLiveTailLimits builds the live-tail caps from live_tail.* (#310):
// the client and rate caps, the byte cap and body limit (#142), and the
// expected load the clients' queues are sized from.
func newLiveTailLimits(cfg *config.Config) *ws.Limits {
	l := ws.NewLimits(cfg.LiveTail.MaxClients, cfg.LiveTail.RateCap)
	applyLiveTailLimits(l, cfg)
	if size, err := config.ParseSize(cfg.ExpectedLoad.EventSize); err == nil {
		l.SetExpectedLoad(size, cfg.ExpectedLoad.EventsPerSecond)
	}
	return l
}

// applyLiveTailLimits sets the live-tail limits a reload can change.
func applyLiveTailLimits(l *ws.Limits, cfg *config.Config) {
	l.Set(cfg.LiveTail.MaxClients, cfg.LiveTail.RateCap)
	l.SetByteCap(cfg.LiveTail.ByteCapBytes())
	l.SetBodyLimit(cfg.Query.ResultBodyLimitBytes())
}

// wireRehydrationTTL connects rehydration.ttl_days reloads (#156) to the
// API and UI servers, and returns the getter the import watcher reads
// the current value through.
func wireRehydrationTTL(r *reloader, apiSrv *api.Server, uiSrv *ui.Server) func() int {
	r.rehydrationSinks = []func(int){apiSrv.SetRehydrationTTLDays, uiSrv.SetRehydrationTTLDays}
	return apiSrv.RehydrationTTLDays
}

// wireConfig lets GET /api/admin/config show the config of every
// reload that applies (#202).
func wireConfig(r *reloader, apiSrv *api.Server) {
	r.configSinks = []func(*config.Config){apiSrv.SetConfig}
}

// reloader implements PRD §13.20's POST /api/admin/reload as well as
// the SIGHUP handler (PRD §7.11.2, §8.4). Only fields tagged
// reloadable:"true" are allowed to differ; non-reloadable diffs cause
// the reload to fail with 422 (field_not_reloadable).
type reloader struct {
	mu      sync.Mutex
	path    string
	current *config.Config
	facets  *facets.Registry
	logger  *slog.Logger
	// sourceSink publishes the new sources' extractors and ingest
	// tokens together (#197, #160). It is the extraction registry's
	// ApplyConfig (#159), which builds every source's extractor from
	// the new config and the saved rules and passes them to the ingest
	// token registry. It does no I/O and can't fail.
	sourceSink func(*config.Config)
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

	// configSinks get the config a reload applied, for
	// GET /api/admin/config (#202).
	configSinks []func(*config.Config)
	// retention gets the config side of the retention policy (#207,
	// #158) and merges it with the values stored from the Admin page.
	// nil skips.
	retention *retention.Manager
	// archive is swapped when a reload changes the active backend's
	// settings (#207); nil skips the rebuild.
	archive         *archive.Live
	archiveObserver archive.InvocationObserver
	scriptLock      *archive.InvocationLock
	archiveInfoSink func(ui.ArchiveInfo)
	// liveTail gets live_tail.max_clients and live_tail.rate_cap (#310).
	// nil skips.
	liveTail *ws.Limits
	// logLevel is the level of the process's logger; a reload sets it
	// from log_level (#257). nil skips.
	logLevel *slog.LevelVar
	// runCtx is the process's run context: a reload's background script
	// probe runs on it, not on the request's context.
	runCtx context.Context
	// probeCancel cancels the running background probe, if any; probes
	// counts them so shutdown can wait.
	probeCancel context.CancelFunc
	probes      sync.WaitGroup
}

func newReloader(path string, current *config.Config, fr *facets.Registry, logger *slog.Logger) *reloader {
	return &reloader{path: path, current: current, facets: fr, logger: logger}
}

type reloadResponse struct {
	Reloaded      bool     `json:"reloaded"`
	DryRun        bool     `json:"dry_run,omitempty"`
	ChangedFields []string `json:"changed_fields"`
	Warnings      []string `json:"warnings"`
}

type reloadRequest struct {
	DryRun bool `json:"dry_run"`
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
// returns 422 with code=field_not_reloadable. A body of
// {"dry_run": true} validates and reports without applying (#207).
func (r *reloader) HandleReload(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	var body reloadRequest
	var badBody string
	raw, err := io.ReadAll(io.LimitReader(req.Body, 1<<20))
	if err != nil {
		badBody = "reading body: " + err.Error()
	} else if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &body); err != nil {
			badBody = "invalid JSON: " + err.Error()
		}
	}
	if badBody != "" {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(reloadErrResponse{Error: reloadErrBody{
			Code:    "bad_request",
			Message: badBody,
		}})
		return
	}
	if body.DryRun {
		// Before Reload, so a dry run that fails is marked too.
		audit.Annotate(req.Context(), "", audit.Target{}, map[string]any{"dry_run": true})
	}
	changed, warnings, err := r.Reload(req.Context(), body.DryRun)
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
		Reloaded:      !body.DryRun,
		DryRun:        body.DryRun,
		ChangedFields: changed,
		Warnings:      warnings,
	})
}

// Reload reads the on-disk config, validates reloadability, and applies
// the changes that we can hot-swap. The current implementation reloads
// the facet registry (the most operator-visible reloadable surface) and
// the logger's level (log_level, #257); other reloadable values are
// accepted and recorded but applied lazily the next time their reader
// looks them up. It also checks the limits against the host as
// detected now (#192) and returns the warnings.
//
// #207: every step that can fail runs before anything is applied, so a
// failed reload leaves the old config in force. The retention policy and,
// when its settings changed, a rebuilt archive backend are applied too. A
// dry run stops after the checks and applies nothing.
func (r *reloader) Reload(ctx context.Context, dryRun bool) ([]string, []string, error) {
	changed, warnings, startProbe, err := r.reload(ctx, dryRun)
	if startProbe != nil {
		go startProbe()
	}
	return changed, warnings, err
}

func (r *reloader) reload(ctx context.Context, dryRun bool) ([]string, []string, func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	next, err := config.Load(r.path)
	if err != nil {
		return nil, nil, nil, err
	}
	viol := r.current.Reloadable(next)
	if len(viol) > 0 {
		return nil, nil, nil, &reloadViolation{fields: viol}
	}
	changed := diffFieldNames(r.current, next)
	layer, err := retentionLayer(next, r.path)
	if err != nil {
		return nil, nil, nil, err
	}
	// #158: what the reload changes about where retention values come
	// from, in the dry run too.
	var retentionWarnings []string
	if r.retention != nil {
		retentionWarnings = r.retention.Describe(layer)
	}
	var newBackend archive.Backend
	if r.archive != nil && archiveSettingsChanged(r.current, next) {
		newBackend, err = buildArchiveBackend(ctx, next, r.logger, r.archiveObserver, r.scriptLock)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("rebuilding archive backend: %w", err)
		}
	}
	if dryRun {
		return changed, append(r.limitWarnings(false), retentionWarnings...), nil, nil
	}
	if r.facets != nil {
		if err := r.facets.Load(ctx, next); err != nil {
			return nil, nil, nil, fmt.Errorf("reloading facets: %w", err)
		}
		for _, warn := range r.facets.Warnings() {
			r.logger.Warn("facet registry warning", "msg", warn)
		}
	}
	if r.sourceSink != nil {
		// #197: every source's extractor is rebuilt, so added, removed
		// and changed sources all take effect. One swap for extractors
		// and tokens, so a removed source is never left with an
		// extractor and no tokens.
		r.sourceSink(next)
	}
	if added, removed, changedSrc := sourceChanges(r.current, next); len(added)+len(removed)+len(changedSrc) > 0 {
		r.logger.Info("sources reloaded", "added", added, "removed", removed, "changed", changedSrc)
	}
	if r.promotions != nil {
		r.promotions.Apply(next.Promoted())
	}
	r.audit.SetRetention(next.Audit.RetentionDuration())
	if r.liveTail != nil {
		applyLiveTailLimits(r.liveTail, next)
	}
	for _, set := range r.rehydrationSinks {
		set(rehydration.DefaultDays(next.Rehydration.TTLDays))
	}
	var startProbe func()
	if newBackend != nil {
		r.archive.Store(newBackend)
		if r.archiveInfoSink != nil {
			r.archiveInfoSink(describeArchive(next, newBackend))
		}
		startProbe = r.prepareProbe(newBackend)
		if startProbe != nil {
			r.logger.Info("archive backend reloaded; probing the script in the background", "backend", next.Archive.Backend)
		} else {
			r.logger.Info("archive backend reloaded", "backend", next.Archive.Backend)
		}
	}
	if r.retention != nil {
		before := r.retention.View()
		r.retention.SetConfig(layer)
		after := r.retention.View()
		if before.Base != after.Base || before.Interval != after.Interval {
			// The effective values, after the merge with the values
			// stored from the Admin page.
			r.logger.Info("retention policy reloaded",
				"max_age", after.Field(retention.FieldMaxAge).Value,
				"max_size", after.Field(retention.FieldMaxSize).Value,
				"archive_before_delete", after.ArchiveBeforeDelete(),
				"evaluation_interval", after.Interval.String())
		}
		for _, w := range retentionWarnings {
			r.logger.Warn(w)
		}
	}
	warnings := append(r.limitWarnings(true), retentionWarnings...)
	r.logger.Info("config reload applied", "changed_fields", changed)
	r.applyLogLevel(next.LogLevel)
	r.current = next
	for _, set := range r.configSinks {
		set(next)
	}
	return changed, warnings, startProbe, nil
}

// applyLogLevel sets the logger's level to log_level (#257). Its line
// is logged under the more verbose of the two levels, so it shows when
// either includes info: a more verbose level is set before the line and
// a quieter one after it.
func (r *reloader) applyLogLevel(level string) {
	if r.logLevel == nil {
		return
	}
	// Validate has already accepted the value.
	to, _ := config.ParseLogLevel(level)
	from := r.logLevel.Level()
	if to == from {
		return
	}
	if to < from {
		r.logLevel.Set(to)
	}
	r.logger.Info("log level reloaded", "from", from.String(), "to", to.String())
	if to > from {
		r.logLevel.Set(to)
	}
}

// archiveSettingsChanged reports whether the active archive backend's
// own settings differ between cur and next (#207). archive.backend
// itself needs a restart.
func archiveSettingsChanged(cur, next *config.Config) bool {
	switch next.Archive.Backend {
	case "s3":
		return !reflect.DeepEqual(cur.Archive.S3, next.Archive.S3)
	case "script":
		return !reflect.DeepEqual(cur.Archive.Script, next.Archive.Script)
	}
	return false
}

// prepareProbe, called with r.mu held after a rebuilt backend is swapped
// in, cancels the probe of the backend it replaced and returns the
// probe of the new one for the caller to start after unlocking, or nil
// when there is nothing to probe or the run context has ended.
func (r *reloader) prepareProbe(be archive.Backend) func() {
	if r.probeCancel != nil {
		r.probeCancel()
		r.probeCancel = nil
	}
	if _, ok := be.(prober); !ok {
		return nil
	}
	runCtx := r.runCtx
	if runCtx == nil {
		runCtx = context.Background()
	}
	if runCtx.Err() != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(runCtx)
	r.probeCancel = cancel
	r.probes.Add(1)
	return func() {
		defer r.probes.Done()
		defer cancel()
		probeScript(ctx, be, r.logger)
	}
}

// limitWarnings checks the startup limits against the host as detected
// now and returns the warnings (never nil). apply also logs them and
// updates the host metrics; a dry run only returns them.
func (r *reloader) limitWarnings(apply bool) []string {
	warnings := []string{}
	if r.detectHost == nil {
		return warnings
	}
	host := r.detectHost()
	if apply && r.metrics != nil {
		r.metrics.SetHost(host)
	}
	w, infos := limits.Recheck(r.limits, host)
	if apply {
		for _, s := range infos {
			r.logger.Info(s)
		}
		for _, s := range w {
			r.logger.Warn(s)
		}
	}
	return append(warnings, w...)
}

// sourceChanges names the sources added, removed and changed (their
// extraction rules or tokens differ) between cur and next, matched by
// name, so reordering the list changes nothing. Only names are
// returned; tokens never reach the log.
func sourceChanges(cur, next *config.Config) (added, removed, changed []string) {
	old := make(map[string]config.Source, len(cur.Sources))
	for _, s := range cur.Sources {
		old[s.Name] = s
	}
	seen := make(map[string]bool, len(next.Sources))
	for _, s := range next.Sources {
		seen[s.Name] = true
		prev, ok := old[s.Name]
		switch {
		case !ok:
			added = append(added, s.Name)
		case !reflect.DeepEqual(prev.Extract, s.Extract) || !slices.Equal(prev.IngestTokens, s.IngestTokens):
			changed = append(changed, s.Name)
		}
	}
	for _, s := range cur.Sources {
		if !seen[s.Name] {
			removed = append(removed, s.Name)
		}
	}
	return added, removed, changed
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
	tok, err := ingesttoken.Generate(*prefix, *bytesN)
	if err != nil {
		return fmt.Errorf("gen-token: %w", err)
	}
	fmt.Println(tok)
	return nil
}

// notifySIGHUP starts catching SIGHUP and returns the channel it is
// delivered on. It registers before it returns, so a SIGHUP sent after
// the call is never handled by the default action (which ends the
// process). The caller stops delivery with signal.Stop; the loop in
// watchSIGHUP never does, so SIGHUP stays caught during shutdown (#197).
func notifySIGHUP() chan os.Signal {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGHUP)
	return ch
}

// watchSIGHUP reloads the config on every SIGHUP delivered on ch until
// ctx ends (PRD §7.11.2). It does not call signal.Stop: after ctx ends,
// a SIGHUP lands in ch's buffer and is dropped, so one sent while the
// process shuts down does not end it.
func watchSIGHUP(ctx context.Context, wg *sync.WaitGroup, ch <-chan os.Signal, r *reloader) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ch:
				r.ReloadFromSignal(ctx)
			}
		}
	}()
}

// ReloadFromSignal is the SIGHUP path: it reloads and records a
// config.reload event as system (#157; the HTTP path is recorded by the
// request middleware).
func (r *reloader) ReloadFromSignal(ctx context.Context) {
	sys := audit.System
	ev := audit.Event{Actor: &sys, Action: "config.reload", Request: "SIGHUP", Target: audit.Target{Type: "setting", Name: "config"}}
	changed, warnings, err := r.Reload(ctx, false)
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
	// LiveTailLimits is shared by the HTML tail server and the JSON one
	// in API.LiveTail (#310); nil gives the HTML server its own defaults.
	LiveTailLimits *ws.Limits
}

// newRouter builds the API server, registers the UI routes on its
// router and adds the HTML live-tail stream. main and the route
// coverage test (auth_routes_test.go) both use it, so the test sees
// every route main serves.
func newRouter(d routerDeps) (*api.Server, *ui.Server, error) {
	srv := api.New(d.API)
	if d.LiveTailLimits != nil {
		d.UI.LiveTailRateCap = d.LiveTailLimits.RateCapPerSecond
	}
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
		Limits:   d.LiveTailLimits,
	})
	srv.Router().Get("/ui/query/stream", htmlTail.Handle)
	return srv, uiSrv, nil
}

// warnAuth logs the startup warnings for sign-in (#157): auth off
// (with the hosts Logpond then answers to, #412), a plain-HTTP cookie,
// and wide trusted_proxies entries with proxy-header sign-in.
func warnAuth(cfg *config.Config, logger *slog.Logger) {
	a := cfg.Auth
	if !a.Enabled {
		logger.Warn("auth: sign-in is off; anyone who can reach the UI or API can change settings and delete data (set auth.enabled)")
		hosts := a.AllowedHosts
		listen := listenName(cfg.ListenAddress)
		if listen != "" {
			hosts = append(slices.Clone(hosts), listen)
		}
		switch {
		case len(a.AllowedHosts) == 0 && listen != "":
			logger.Warn("auth: with sign-in off, only requests for localhost, an IP address or listen_address are answered; if you reach Logpond by another host name, list it in auth.allowed_hosts (LOGPOND_AUTH_ALLOWED_HOSTS)", "listen_address", listen)
		case len(a.AllowedHosts) == 0:
			logger.Warn("auth: with sign-in off, only requests for localhost or an IP address are answered; if you reach Logpond by a host name, list it in auth.allowed_hosts (LOGPOND_AUTH_ALLOWED_HOSTS)")
		case slices.Contains(a.AllowedHosts, "*"):
			logger.Warn("auth: auth.allowed_hosts has *, so with sign-in off any website can point a host name at Logpond and read and change it through a visitor's browser; list the names you use instead")
		default:
			logger.Info("auth: with sign-in off, only requests for localhost, an IP address or a listed host name are answered", "allowed_hosts", hosts)
		}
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

// listenName is listen_address when it is a host name that has to be
// named as answered with sign-in off, or "".
func listenName(addr string) string {
	if _, err := netip.ParseAddr(strings.Trim(addr, "[]")); err == nil || strings.EqualFold(addr, "localhost") {
		return ""
	}
	return addr
}

// sealingGate hands the segment manager's sealing reads their grants
// from the executor's sealed-read pool (#209).
type sealingGate struct{ e *query.Executor }

func (g sealingGate) Acquire(ctx context.Context, bytesPerThread int64, maxThreads int) (segments.SealingGrant, error) {
	x, err := g.e.AcquireSealing(ctx, bytesPerThread, maxThreads)
	return segments.SealingGrant(x), err
}

func (g sealingGate) AcquireReplay(ctx context.Context, bytes, headroom int64) (segments.SealingGrant, bool) {
	x, ok := g.e.AcquireSealingReplay(ctx, bytes, headroom)
	return segments.SealingGrant(x), ok
}

func (g sealingGate) ReserveSpill(n int64) func() { return g.e.ReserveSealingSpill(n) }
