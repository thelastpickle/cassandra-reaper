package service

// Java member                              | Go member                          | Notes
// LOG                                      | logging.For(autoSchedulingManagerLogger) | Java's message texts, rendered with fmt.Sprintf.
// repairAutoSchedulingManager (static)     | done (per instance)                | Go keeps no process-wide singleton: a second Start on the same manager warns, as Java's second start does. Wiring (RGO-43) creates one manager.
// extends TimerTask                        | Start / Stop                       | One goroutine with a fixed-delay timer; Stop is Go-only (Java's Timer is never cancelled).
// context                                  | appCtx                             |
// clusterRepairScheduler                   | clusterRepairScheduler             | clusterRepairScheduling: the seam Java's test mocks.
// AutoSchedulingManager(context, dao)      | NewAutoSchedulingManagerForContext | Java's private constructor; returns ClusterRepairScheduler's construction error.
// AutoSchedulingManager(context, scheduler)| NewAutoSchedulingManager           |
// start (static synchronized)              | Start                              | Instance method (see above).
// run                                      | Run                                | Returns the GetClusters error; the loop logs it and polls again (Java bug fixed 2026-12-16: there it kills the Timer thread).

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// autoSchedulingManagerLogger is the Java logger name of the code ported from AutoSchedulingManager.
const autoSchedulingManagerLogger = "io.cassandrareaper.service.AutoSchedulingManager"

// clusterRepairScheduling is what AutoSchedulingManager needs of ClusterRepairScheduler.
type clusterRepairScheduling interface {
	ScheduleRepairs(ctx context.Context, cluster core.Cluster) error
}

var _ clusterRepairScheduling = (*ClusterRepairScheduler)(nil)

// AutoSchedulingManager periodically creates repair schedules for the keyspaces of every
// cluster.
//
// Java: AutoSchedulingManager
type AutoSchedulingManager struct {
	appCtx                 *AppContext
	clusterRepairScheduler clusterRepairScheduling

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// NewAutoSchedulingManagerForContext returns a manager over a new ClusterRepairScheduler.
//
// Java: AutoSchedulingManager.<init>(context, repairRunDao)
func NewAutoSchedulingManagerForContext(ctx context.Context, appCtx *AppContext, repairRunDao storage.RepairRunDAO) (*AutoSchedulingManager, error) {
	clusterRepairScheduler, err := NewClusterRepairScheduler(ctx, appCtx, repairRunDao)
	if err != nil {
		return nil, err
	}
	return NewAutoSchedulingManager(appCtx, clusterRepairScheduler), nil
}

// NewAutoSchedulingManager returns a manager over clusterRepairScheduler.
//
// Java: AutoSchedulingManager.<init>(context, clusterRepairScheduler)
func NewAutoSchedulingManager(appCtx *AppContext, clusterRepairScheduler clusterRepairScheduling) *AutoSchedulingManager {
	return &AutoSchedulingManager{appCtx: appCtx, clusterRepairScheduler: clusterRepairScheduler}
}

// Start runs Run after AutoScheduling.InitialDelayPeriod, then PeriodBetweenPolls after each Run
// returns (Java's Timer.schedule(task, delay, period) is fixed-delay on one thread), until ctx is
// done or Stop is called. Calling Start again warns and does nothing, as Java's second start.
//
// Java: AutoSchedulingManager.start
func (m *AutoSchedulingManager) Start(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done != nil {
		logging.For(autoSchedulingManagerLogger).Warn("there is already one instance of AutoSchedulingManager running, not starting new one")
		return
	}
	auto := m.appCtx.Config.AutoScheduling
	initialDelay, period := auto.InitialDelayPeriod, auto.PeriodBetweenPolls
	logging.For(autoSchedulingManagerLogger).Info(fmt.Sprintf(
		"Starting new AutoSchedulingManager instance. First check in %dms. Subsequent polls every %dms",
		initialDelay.Milliseconds(), period.Milliseconds()))

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	m.cancel, m.done = cancel, done
	go func() {
		defer close(done)
		timer := time.NewTimer(initialDelay)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			if err := m.Run(ctx); err != nil {
				if ctx.Err() != nil {
					return // stopping: the error is the cancellation's
				}
				// Deviation (decision 2026-12-16): in Java the exception escapes TimerTask.run
				// and kills the Timer thread, ending auto-scheduling until a restart. Go logs it
				// and polls again after the period.
				logging.For(autoSchedulingManagerLogger).Error("Failed listing clusters for auto-scheduling", "error", err)
			}
			timer.Reset(period)
		}
	}()
}

// Stop cancels the loop Start began and waits for a Run in progress to return. Go-only: Java's
// Timer is never cancelled; wiring (RGO-43) calls it at shutdown. A stopped manager can be
// started again.
func (m *AutoSchedulingManager) Stop() {
	m.mu.Lock()
	cancel, done := m.cancel, m.done
	m.cancel, m.done = nil, nil
	m.mu.Unlock()
	if done == nil {
		return
	}
	cancel()
	<-done
}

// Run schedules the repairs of every stored cluster. A failure (error or panic) on one cluster
// is logged and the next cluster still runs; only the cluster listing's error is returned.
//
// Java: AutoSchedulingManager.run
func (m *AutoSchedulingManager) Run(ctx context.Context) error {
	logging.For(autoSchedulingManagerLogger).Debug("Checking cluster keyspaces to identify which ones require repair schedules...")
	clusters, err := m.appCtx.Storage.ClusterDao().GetClusters(ctx)
	if err != nil {
		return err
	}
	for _, cluster := range clusters {
		if err := m.scheduleRepairs(ctx, cluster); err != nil {
			// Java logs the Cluster object, which has no toString; the name is what identifies it.
			logging.For(autoSchedulingManagerLogger).Error(fmt.Sprintf("Error while scheduling repairs for cluster %s", cluster.Name), "error", err)
		}
	}
	return nil
}

// scheduleRepairs is Java's try block: a panic is Java's RuntimeException, caught like an error.
func (m *AutoSchedulingManager) scheduleRepairs(ctx context.Context, cluster core.Cluster) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return m.clusterRepairScheduler.ScheduleRepairs(ctx, cluster)
}
