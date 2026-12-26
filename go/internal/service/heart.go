package service

// Only Heart's single-instance path is ported: percent-repaired collection for incremental
// schedules.
//
// Java member                          | Go member                        | Notes
// GAUGES_REGISTERED, registerGauges    | (none)                           | dropped: distributed-only. The ForkJoinPool gauges (runningThreadCount, activeThreadCount, queuedTaskCount, queuedSubmissionCount) describe a pool Go does not have.
// LOG                                  | logging.For(heartLogger)         | Java's message texts.
// DEFAULT_MAX_FREQUENCY, maxBeatFrequencyMillis | (none)                  | dropped: distributed-only (heartbeat saving and generic metrics).
// lastBeat, lastMetricBeat             | (none)                           | dropped: distributed-only.
// lastPercentRepairedBeat              | lastPercentRepairedBeat          | atomic.Int64 of epoch millis from appCtx.Clock.
// forkJoinPool (ForkJoinPool(64))      | ctx, cancel, wg, closed          | No pool (concurrency-caps decision, 2026-12-15): the beat runs in a tracked goroutine, clusters and nodes in plain goroutines.
// context, metricsService              | appCtx, metricsService           |
// updatingNodeMetrics                  | updatingNodeMetrics              | atomic.Bool.
// create(context)                      | NewHeart                         |
// create(context, maxBeatFrequencyMillis) | (none)                        | dropped: distributed-only (only the max frequency differs).
// timer                                | (inline)                         | appCtx.Metrics.Timer(metrics.Name(heartClass, ...)).
// beat (synchronized)                  | Beat                             | mu. After Close: does nothing (Java: RejectedExecutionException out of beat). A GetClusters error is logged (Go-only line; Java's is lost in the swallowed ForkJoinTask).
// isCurrentlyUpdatingNodeMetrics       | isCurrentlyUpdatingNodeMetrics   | Returns a bool (Java: a fresh AtomicBoolean copy).
// close                                | Close                            | Waits for the beat at most closeTimeout (10 s, awaitTermination), then cancels its context (shutdownNow). Idempotent.
// updateMetricsForCollocatedModes      | (none)                           | dropped: distributed-only.
// updateMetricsForClusters             | updateMetricsForClusters         | parallelStream → one goroutine per cluster and per node, waited for.
// updatePercentRepairedForNode         | updatePercentRepairedForNode     | The node is always given (the empty Optional is SIDECAR only: dropped). Java bug fixed (2026-12-16): the interval check and timestamp move to updateMetricsForClusters, once per beat.
// updateMetricsForNode                 | (none)                           | dropped: distributed-only.
// canPerformBeat                       | canPerformBeat                   |
// isDistributedAndCollocated           | (none)                           | Always false with one instance: its branches are dropped.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

// heartLogger is the Java logger name of the code ported from Heart.
const heartLogger = "io.cassandrareaper.service.Heart"

const heartClass = "io.cassandrareaper.service.Heart"

// heartCloseTimeout is how long Close waits for a running beat: Java's awaitTermination(10s).
const heartCloseTimeout = 10 * time.Second

// Heart collects, on each beat, the percent-repaired metrics of the incremental schedules of
// every ACTIVE cluster, from every live node.
//
// Java: Heart
type Heart struct {
	appCtx                  *AppContext
	metricsService          *MetricsService
	lastPercentRepairedBeat atomic.Int64 // epoch millis
	updatingNodeMetrics     atomic.Bool

	mu           sync.Mutex // Java's synchronized beat; guards closed and wg.Add
	closed       bool
	wg           sync.WaitGroup
	ctx          context.Context
	cancel       context.CancelFunc
	closeTimeout time.Duration
	closeOnce    sync.Once
	waitOnce     sync.Once
	waitDone     chan struct{}
}

// NewHeart returns a Heart whose percent-repaired beat is due at once.
//
// Java: Heart.create(context)
func NewHeart(appCtx *AppContext) *Heart {
	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // G118: cancel is kept in h.cancel and Close calls it
	h := &Heart{
		appCtx:         appCtx,
		metricsService: NewMetricsService(appCtx),
		ctx:            ctx,
		cancel:         cancel,
		closeTimeout:   heartCloseTimeout,
		waitDone:       make(chan struct{}),
	}
	h.lastPercentRepairedBeat.Store(appCtx.Clock.Now().Add(-time.Hour).UnixMilli())
	return h
}

// Beat starts collecting percent-repaired metrics in the background unless a collection is
// already running.
//
// Java: Heart.beat
func (h *Heart) Beat() {
	h.mu.Lock()
	defer h.mu.Unlock()
	// dropped: distributed-only (saveHeartbeat and isDistributed detection)
	// dropped: distributed-only (updateMetricsForCollocatedModes when distributed and collocated)

	// In standalone/non collocated Reaper mode, only percent repaired metrics
	// are collected for incremental repair schedules
	if h.closed {
		return
	}
	if !h.updatingNodeMetrics.Swap(true) {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			stop := h.appCtx.Metrics.Timer(metrics.Name(heartClass, "updatingNodeMetrics")).Time()
			defer func() {
				stop()
				h.updatingNodeMetrics.Store(false)
			}()
			clusters, err := h.appCtx.Storage.ClusterDao().GetClusters(h.ctx)
			if err != nil {
				logging.For(heartLogger).Error("Failed listing clusters for heartbeat", "error", err)
				return
			}
			h.updateMetricsForClusters(h.ctx, h.appCtx.ClusterFacade, clusters)
		}()
	}
}

// isCurrentlyUpdatingNodeMetrics reports whether a beat is collecting metrics.
//
// Java: Heart.isCurrentlyUpdatingNodeMetrics
func (h *Heart) isCurrentlyUpdatingNodeMetrics() bool {
	return h.updatingNodeMetrics.Load()
}

// Close stops later beats, waits for a running one at most closeTimeout, then cancels it.
//
// Java: Heart.close
func (h *Heart) Close() {
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	// No wg.Add can follow: Beat adds under mu with closed false.
	h.waitOnce.Do(func() {
		go func() {
			h.wg.Wait()
			close(h.waitDone)
		}()
	})
	timer := time.NewTimer(h.closeTimeout)
	defer timer.Stop()
	select {
	case <-h.waitDone:
	case <-timer.C:
		logging.For(heartLogger).Warn(fmt.Sprintf("Heart stopped waiting for its goroutines after %s", h.closeTimeout))
	}
	h.closeOnce.Do(h.cancel)
}

// updateMetricsForClusters collects percent-repaired metrics from every live node of every
// ACTIVE cluster, one goroutine per cluster and per node, and returns when all are done. It does
// so at most once per PercentRepairedCheckIntervalMinutes.
//
// Deviation (decision 2026-12-16): Java checks and sets the Heart-wide timestamp in each node's
// task, without synchronisation, so a node whose check comes after another node finished is
// skipped until the next interval. Go decides once per beat whether the check is due, collects
// every node, and sets the timestamp when all are done.
//
// Java: Heart.updateMetricsForClusters
func (h *Heart) updateMetricsForClusters(ctx context.Context, clusterFacade ClusterFacade, clusters []core.Cluster) {
	interval := time.Duration(h.appCtx.Config.PercentRepairedCheckIntervalMinutes) * time.Minute
	percentRepairedDue := h.canPerformBeat(&h.lastPercentRepairedBeat, interval.Milliseconds())
	var clustersWG sync.WaitGroup
	for _, cluster := range clusters {
		if cluster.State != core.ClusterStateActive {
			continue
		}
		clustersWG.Go(func() {
			liveNodes, err := clusterFacade.GetLiveNodes(ctx, cluster)
			if err != nil {
				logging.For(heartLogger).Error(fmt.Sprintf("Couldn't list live nodes in cluster %s", cluster.Name), "error", err)
				return
			}
			var nodesWG sync.WaitGroup
			for _, hostname := range liveNodes {
				if h.appCtx.ManagementConnectionFactory.GetHostConnectionCounters().GetSuccessfulConnections(hostname) < 0 {
					continue
				}
				node := core.Node{ClusterName: cluster.Name, Hostname: hostname}
				nodesWG.Go(func() {
					// dropped: distributed-only (updateMetricsForNode when distributed and collocated)
					if !percentRepairedDue {
						return
					}
					if err := h.updatePercentRepairedForNode(ctx, node, cluster); err != nil {
						logging.For(heartLogger).Error(fmt.Sprintf("Couldn't extract metrics for node %s in cluster %s",
							node.Hostname, cluster.Name), "error", err)
					}
				})
			}
			nodesWG.Wait()
		})
	}
	clustersWG.Wait()
	if percentRepairedDue {
		h.lastPercentRepairedBeat.Store(h.appCtx.Clock.Now().UnixMilli())
	}
}

// updatePercentRepairedForNode stores node's percent-repaired metrics for each incremental
// schedule of cluster. updateMetricsForClusters decides whether the check is due (see there).
//
// Java: Heart.updatePercentRepairedForNode
func (h *Heart) updatePercentRepairedForNode(ctx context.Context, node core.Node, cluster core.Cluster) error {
	incrementalRepairSchedules, err := h.appCtx.Storage.RepairScheduleDao().
		GetRepairSchedulesForClusterIncremental(ctx, cluster.Name, true)
	if err != nil {
		return err
	}
	for _, sched := range incrementalRepairSchedules {
		if err := h.metricsService.GrabAndStorePercentRepairedMetrics(ctx, node, sched); err != nil {
			var re *core.ReaperError
			if !errors.As(err, &re) {
				return err // Java: a RuntimeException leaves the loop for the per-node catch.
			}
			logging.For(heartLogger).Error(fmt.Sprintf("Couldn't extract %% repaired metrics for node %s in cluster %s",
				node.Hostname, node.ClusterName), "error", err)
		}
	}
	return nil
}

// canPerformBeat reports whether interval millis have passed since lastBeat.
//
// Java: Heart.canPerformBeat
func (h *Heart) canPerformBeat(lastBeat *atomic.Int64, interval int64) bool {
	return lastBeat.Load()+interval <= h.appCtx.Clock.Now().UnixMilli()
}
