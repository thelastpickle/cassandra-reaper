package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api"
	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/httpproxy"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage/cassandra"
)

// initializeStorageLogger is the Java logger name of the code ported from InitializeStorage.
const initializeStorageLogger = "io.cassandrareaper.storage.InitializeStorage"

const (
	// heartbeatPeriod is ReaperApplication.scheduleHeartbeat's scheduleAtFixedRate(..., 0, 10, SECONDS).
	heartbeatPeriod = 10 * time.Second
	// resumePeriod is ReaperApplication.scheduleRepairManager's scheduleWithFixedDelay(..., 10, 10, SECONDS).
	resumePeriod = 10 * time.Second
	// purgePeriod is ReaperApplication.schedulePurge's scheduleWithFixedDelay(..., 0, 1, HOURS).
	purgePeriod = time.Hour
	// shutdownTimeout is Kubernetes' default termination grace period (and Dropwizard's
	// shutdownGracePeriod): the whole shutdown finishes within it.
	shutdownTimeout = 30 * time.Second
	// storageRetry and maxStorageFailures are ReaperApplication.tryInitializeStorage's.
	storageRetry       = 10 * time.Second
	maxStorageFailures = 60
)

// appDeps are the parts tests replace; a zero field is the real one.
type appDeps struct {
	factory management.ConnectionFactory // nil: the Management API factory (httpproxy)
	clock   service.Clock                // nil: the wall clock
	// ready, when set, is called with the bound addresses once the servers listen.
	ready func(app, admin net.Addr)
	// logClock is the log files' clock (config.StartupOptions.LogClock); nil: the wall clock.
	logClock func() time.Time
	// storageRetry is the wait between two attempts to open Cassandra storage; 0: Java's.
	storageRetry time.Duration
	// resumePeriod is the wait before the runs are resumed again; 0: Java's.
	resumePeriod time.Duration
}

// wallClock is the process clock, shared by every component.
type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// app holds every component of a running server, so that shutdown can stop them in order.
// Every field is nil until start has built it.
type app struct {
	cfg     *config.Config
	environ []string
	stop    <-chan struct{} // closed on SIGTERM; start only watches it while it waits for the storage
	root    *slog.Logger    // unnamed: handed to the components, which name their records
	logger  *slog.Logger    // ReaperApplication
	// requestLog is server.requestLog's (nil: none); the log closer closes its files.
	requestLog *logging.RequestLog
	deps       appDeps

	store         storage.Store
	stopFactory   context.CancelFunc // ends the Management API factory's TLS watcher and job pollers
	appCtx        *service.AppContext
	repairManager *service.RepairManager
	srv           *api.Server
	sm            *service.SchedulingManager
	asm           *service.AutoSchedulingManager
	heart         *service.Heart
	stopLoops     context.CancelFunc // ends the heartbeat and purge loops
	loops         sync.WaitGroup
}

// runServer runs the server from file (reaper server <file>; "" for Docker mode) until ctx
// ends, then shuts it down. It returns the exit code: 1 when the configuration is refused,
// startup fails, or shutdown overruns shutdownTimeout.
//
// Java: ReaperApplication.run, then Dropwizard's lifecycle at shutdown
func runServer(ctx context.Context, file string, environ []string, stdout, stderr io.Writer, deps appDeps) int {
	cfg, root, requestLog, closer := startup(file, environ, stdout, stderr, deps.logClock)
	if cfg == nil {
		return 1
	}
	// Last, after the shutdown's lines: the HTTP servers and the engine have stopped by then.
	defer closeLogs(closer, stderr)
	logger := logging.Named(root, reaperApplicationLogger)
	a := &app{stop: ctx.Done(), cfg: cfg, environ: environ, root: root, logger: logger, requestLog: requestLog, deps: deps}
	if err := a.start(); err != nil { //nolint:contextcheck // what start builds outlives ctx: shutdown stops it, in order, once ctx has ended
		logger.Error("Reaper failed to start", "error", err)
		return 1
	}
	<-ctx.Done()
	logger.Info("Reaper is shutting down") // Go only
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := a.shutdown(sctx); err != nil { //nolint:contextcheck // ctx has ended here: the shutdown needs a live context with its own deadline
		logger.Error("Reaper did not stop cleanly", "error", err)
		return 1
	}
	logger.Info("Reaper stopped") // Go only
	return 0
}

// start builds and starts every component in ReaperApplication.run's order. On error it stops
// what it started, in reverse order, before returning.
//
// Java: ReaperApplication.run
func (a *app) start() (err error) {
	defer func() {
		if err != nil {
			sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			_ = a.shutdown(sctx)
		}
	}()
	cfg, logger := a.cfg, a.logger
	clock := a.deps.clock
	if clock == nil {
		clock = wallClock{}
	}
	// Java logs the configuration field by field at Debug in checkConfiguration; Go logs it once,
	// with the JWT secret and the passwords redacted (Config.LogValue).
	logger.Info("Effective configuration", "config", cfg)

	// Java: context.metricRegistry = environment.metrics(), plus the DropwizardExports and the
	// /prometheusMetrics servlet (served by api.New below).
	reg := metrics.NewDropwizardRegistry()
	// Java: "initializing runner thread pool with {} threads and {} repair runners" is not
	// logged: the RepairRunner pool is gone (REAPER_REPAIR_RUN_THREADS is ignored).

	a.appCtx = service.NewAppContext()
	logger.Info("initializing storage of type: " + cfg.StorageType)
	if a.store, err = a.openStorage(clock); err != nil {
		return err
	}
	a.appCtx.Config = cfg
	a.appCtx.Storage = a.store
	a.appCtx.Metrics = reg
	a.appCtx.Clock = clock

	// Java: initializeManagement. Only the HTTP factory exists (RGO-03 refuses JMX).
	factory := a.deps.factory
	if factory == nil {
		logger.Info("no management connection factory given in context, creating default")
		var fctx context.Context
		fctx, a.stopFactory = context.WithCancel(context.Background())
		factory = httpproxy.NewFactory(fctx, cfg.HTTPManagement, reg)
	}
	a.appCtx.ManagementConnectionFactory = factory
	// Java: maybeInitializeSidecarMode, after the scheduling manager's start. Here nothing runs before
	// the local node is known.
	if isSidecar(cfg) {
		if a.appCtx.LocalNode, err = a.findLocalNode(context.Background(), factory); err != nil {
			return err
		}
	}
	// Java builds a ClusterFacade per caller (ClusterFacade.create(context)); one per process
	// shares its caches, as Java's static ones are.
	a.appCtx.ClusterFacade = management.NewClusterFacade(clusterFacadeConfig(cfg, a.store, a.appCtx.LocalNode), factory, a.store.ClusterDao(), clock)

	if isSidecar(cfg) {
		if err := a.registerSidecarCluster(context.Background()); err != nil {
			return err
		}
	}

	// Java: context.repairManager = RepairManager.create(...)
	a.repairManager = service.NewRepairManagerFromContext(a.appCtx,
		time.Duration(cfg.RepairManagerSchedulingIntervalSeconds)*time.Second, cfg.MaxParallelRepairs,
		a.store.RepairRunDao())
	a.appCtx.RepairManager = a.repairManager

	// Java: the accessControl block (UserStore, JWT, AuthLoginResource, WebuiAuthenticationFilter).
	// Java runs it after registering the resources below; Go needs it first, as api.New takes it.
	// Only the order of their log lines differs.
	authn, err := auth.New(cfg.AccessControl, clock, a.root)
	if err != nil {
		return err
	}

	// Java: CORS, health check, PingResource, ClusterResource, RepairRunResource,
	// RepairScheduleResource, ReaperResource... Building the resources registers the gauges of
	// the stored schedules (RepairScheduleService.create). The scheduling manager is built here
	// because the schedule resource needs it; it starts below, at Java's place.
	logger.Info("creating resources and registering endpoints")
	a.sm = service.NewSchedulingManager(a.appCtx, a.store.RepairRunDao())
	a.srv, err = api.New(api.Options{
		Config:            cfg,
		Storage:           a.store,
		Clock:             clock,
		Logger:            a.root,
		Auth:              authn,
		Metrics:           metrics.Handler(reg, a.root),
		App:               a.appCtx,
		SchedulingManager: a.sm,
		Version:           version,
		RequestLog:        a.requestLog,
	})
	if err != nil {
		return err
	}

	// Java: Thread.sleep(1000). Skipped: it waits for nothing Go starts asynchronously.

	// Java: context.schedulingManager = SchedulingManager.create(...); schedulingManager.start()
	a.appCtx.SchedulingManager = a.sm
	a.sm.Start(context.Background())

	// Java: if (config.hasAutoSchedulingEnabled()) AutoSchedulingManager.start(...)
	if cfg.AutoScheduling.Enabled {
		logger.Debug(fmt.Sprintf("using specified configuration for auto scheduling: %+v", cfg.AutoScheduling))
		a.asm, err = service.NewAutoSchedulingManagerForContext(context.Background(), a.appCtx, a.store.RepairRunDao())
		if err != nil {
			return err
		}
		a.asm.Start(context.Background())
	}

	// Java: the two checkStates refusing SIDECAR and EACH without distributed storage:
	// config.Validate already refused both.
	logger.Info("resuming pending repair runs")

	loopCtx, stopLoops := context.WithCancel(context.Background())
	a.stopLoops = stopLoops
	// SIDECAR mode must be distributed. ALL, EACH and LOCAL are lazy: the heart waits until it sees
	// several instances.
	a.appCtx.IsDistributed.Store(isSidecar(cfg))
	// Java: scheduleRepairManager.
	a.loops.Go(func() { a.resumeLoop(loopCtx) })
	// Java: scheduleHeartbeat.
	a.heart = service.NewHeart(a.appCtx)
	a.loops.Go(func() { a.heartbeatLoop(loopCtx) })

	// Java: context.repairManager.resumeRunningRepairRuns(); its exception fails run().
	if err := a.repairManager.ResumeRunningRepairRuns(context.Background()); err != nil {
		return err
	}
	// Java: schedulePurge.
	a.loops.Go(func() { a.purgeLoop(loopCtx) })

	// Java's Jetty starts after run() returns, so after the steps above.
	if err := a.srv.Start(); err != nil {
		return err
	}
	logger.Info("Initialization complete!")
	logger.Warn("Reaper is ready to get things done!")
	if a.deps.ready != nil {
		a.deps.ready(a.srv.AppAddr(), a.srv.AdminAddr())
	}
	return nil
}

// openStorage opens the storage and migrates it. SQLite opens at once or fails. Cassandra may still
// be starting: any failure is tried again, up to maxStorageFailures times, until stop. Not tried
// again (Go only): TLS stores that cannot be read, and a schema that Go does not migrate.
//
// Java: ReaperApplication.tryInitializeStorage, InitializeStorage.initializeStorageBackend
func (a *app) openStorage(clock service.Clock) (storage.Store, error) {
	if !strings.EqualFold(a.cfg.StorageType, "cassandra") {
		s, err := storage.NewStorage(a.cfg.PersistenceStoragePath, storage.Options{Clock: clock})
		if err != nil {
			return nil, err // not s: a nil *Storage in the interface is not nil
		}
		return s, nil
	}
	tlsConfig, err := cassandraTLS(*a.cfg.Cassandra, a.environ)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-a.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	for failures := 1; ; failures++ {
		logging.For(initializeStorageLogger).Info("Initializing the database and performing schema migrations")
		s, err := cassandra.Open(ctx, *a.cfg.Cassandra, cassandra.Options{InstanceID: a.appCtx.ReaperInstanceID, Clock: clock, TLS: tlsConfig,
			HangingRepairTimeoutMins: a.cfg.HangingRepairTimeoutMins, SkipMigration: skipSchemaMigration(a.environ)})
		if err == nil {
			return s, nil
		}
		if _, ok := errors.AsType[*cassandra.SchemaVersionError](err); ok {
			return nil, err
		}
		a.logger.Error("Storage is not ready yet, trying again to connect shortly...", "error", err)
		if failures > maxStorageFailures {
			return nil, errors.New("Too many failures when trying to connect storage. Exiting :'(") //lint:ignore ST1005 Java's text
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("stopped while waiting for the storage: %w", ctx.Err())
		case <-time.After(cmp.Or(a.deps.storageRetry, storageRetry)):
		}
	}
}

// resumeLoop, while this instance is distributed, takes part in the runs that others started and takes
// over what an instance that died left behind, resumePeriod after the last time, until ctx ends. One that
// is alone on Cassandra storage only looks for segments that lost their lead.
//
// Java: ReaperApplication.scheduleRepairManager
func (a *app) resumeLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(cmp.Or(a.deps.resumePeriod, resumePeriod)):
		}
		if !a.appCtx.IsDistributed.Load() {
			if err := a.repairManager.AbortOrphanedSegments(ctx); err != nil && ctx.Err() == nil {
				a.logger.Error("Couldn't abort the segments that lost their lead", "error", err)
			}
			continue
		}
		if err := a.repairManager.ResumeRunningRepairRuns(ctx); err != nil && ctx.Err() == nil {
			a.logger.Error("Couldn't resume running repair runs", "error", err)
		}
	}
}

// heartbeatLoop beats at once, then every heartbeatPeriod until ctx ends. Beat waits for the
// heartbeat only, and skips the metrics while the last beat's are still collected, so beats never
// overlap, as with Java's single-scheduler fixed rate.
//
// Java: ReaperApplication.scheduleHeartbeat
func (a *app) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(heartbeatPeriod)
	defer t.Stop()
	for {
		if err := a.heart.Beat(ctx); err != nil && ctx.Err() == nil {
			a.logger.Error("Couldn't heartbeat", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// purgeLoop purges at once, then purgePeriod after each purge ends, until ctx ends.
//
// Java: ReaperApplication.schedulePurge
func (a *app) purgeLoop(ctx context.Context) {
	purgeManager := service.NewPurgeService(a.appCtx, a.store.RepairRunDao())
	for {
		purgedRuns, err := purgeManager.PurgeDatabase(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			a.logger.Error("Failed purging repair runs from history", "error", err)
		default:
			a.logger.Info(fmt.Sprintf("Purged %d repair runs from history", purgedRuns))
		}
		t := time.NewTimer(purgePeriod)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// shutdown stops what start built, in order: the HTTP servers (draining requests), the
// periodic loops, the schedulers, the repair runners, the heart, the Management API factory
// and the storage. Running segments are left as they are, as Java does. It returns ctx's
// error if the steps overrun ctx; they keep running in the background then.
func (a *app) shutdown(ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- a.stopAll(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("shutdown: %w", ctx.Err())
	}
}

func (a *app) stopAll(ctx context.Context) error {
	var errs []error
	if a.srv != nil {
		// Dropwizard bounds the connectors' drain by server.shutdownGracePeriod (30 s in Docker
		// mode, as the overall shutdown).
		hctx, cancel := context.WithTimeout(ctx, a.cfg.Server.ShutdownGracePeriod)
		err := a.srv.Shutdown(hctx)
		cancel()
		if err != nil {
			errs = append(errs, err)
		}
	}
	if a.stopLoops != nil {
		a.stopLoops()
		a.loops.Wait()
	}
	if a.sm != nil {
		a.sm.Stop()
	}
	if a.asm != nil {
		a.asm.Stop()
	}
	if a.repairManager != nil {
		a.repairManager.Close() // waits for the runners at most 30 s
	}
	if a.heart != nil {
		a.heart.Close()
	}
	if a.stopFactory != nil {
		a.stopFactory()
	}
	if a.store != nil {
		if err := a.store.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// clusterFacadeConfig is what the cluster facade reads of cfg, store and the local node (Java's ClusterFacade reads
// context.config). A clusterTimeoutInDays of 0 takes the facade's fallback of 7.
func clusterFacadeConfig(cfg *config.Config, store storage.Store, localNode core.Node) management.ClusterFacadeConfig {
	facade := management.ClusterFacadeConfig{
		DatacenterAvailability: cfg.DatacenterAvailability,
		ClusterTimeoutInDays:   cfg.ClusterTimeoutInDays,
		EnforcedLocalNode:      cfg.EnforcedLocalNode,
		LocalNode:              localNode.Hostname,
	}
	if distributed, ok := storage.AsDistributed(store); ok {
		facade.Operations = distributed.OperationsDao()
	}
	return facade
}
