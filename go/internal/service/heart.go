package service

// Java member                          | Go member                        | Notes
// GAUGES_REGISTERED, registerGauges    | (none)                           | Dropped: the ForkJoinPool gauges (runningThreadCount, activeThreadCount, queuedTaskCount, queuedSubmissionCount) describe a pool Go does not have.
// LOG                                  | logging.For(heartLogger)         | Java's message texts.
// DEFAULT_MAX_FREQUENCY, maxBeatFrequencyMillis | maxBeatFrequency        |
// lastBeat                             | lastBeat                         | time.Time, guarded by mu.
// lastMetricBeat                       | (none)                           | Dropped with the generic metrics (see MetricsService).
// lastPercentRepairedBeat              | lastPercentRepairedBeat          | atomic.Int64 of epoch millis from appCtx.Clock.
// forkJoinPool (ForkJoinPool(64))      | ctx, cancel, wg, closed          | No pool (concurrency-caps decision, 2026-12-15): the beat runs in a tracked goroutine, clusters and nodes in plain goroutines.
// context, metricsService              | appCtx, metricsService           |
// updatingNodeMetrics                  | updatingNodeMetrics              | atomic.Bool.
// create(context)                      | NewHeart                         |
// create(context, maxBeatFrequencyMillis) | (none)                        | Tests only: Go's move the clock.
// timer                                | (inline)                         | appCtx.Metrics.Timer(metrics.Name(heartClass, ...)).
// beat (synchronized)                  | Beat                             | mu. Returns the storage's error, for the caller to log; ctx bounds the storage calls only. After Close: does nothing (Java: RejectedExecutionException out of beat). A GetClusters error is logged (Go-only line; Java's is lost in the swallowed ForkJoinTask).
// isCurrentlyUpdatingNodeMetrics       | isCurrentlyUpdatingNodeMetrics   | Returns a bool (Java: a fresh AtomicBoolean copy).
// close                                | Close                            | Waits for the beat at most closeTimeout (10 s, awaitTermination), then cancels its context (shutdownNow). Idempotent.
// updateMetricsForCollocatedModes      | Beat, updateMetricsForLocalNode  | SIDECAR reads the local node only; the other modes' task stores the compactions too. Deviation: SIDECAR takes the schedules of the local node's cluster (Java: of the storage's first cluster).
// updateMetricsForClusters             | updateMetricsForClusters         | parallelStream → one goroutine per cluster and per node, waited for.
// updatePercentRepairedForNode         | updatePercentRepairedForNode     | The node is always given (SIDECAR: AppContext.LocalNode). Java bug fixed (2026-12-16): the interval check and timestamp move to updateMetricsForClusters, once per beat.
// updateMetricsForNode                 | updateMetricsForNode             | Compaction stats only (see lastMetricBeat).
// canPerformBeat                       | canPerformBeat                   |
// isDistributedAndCollocated           | isDistributedAndCollocated       |

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// heartLogger is the Java logger name of the code ported from Heart.
const heartLogger = "io.cassandrareaper.service.Heart"

const heartClass = "io.cassandrareaper.service.Heart"

// heartCloseTimeout is how long Close waits for a running beat: Java's awaitTermination(10s).
const heartCloseTimeout = 10 * time.Second

// maxBeatFrequency is the least time between two heartbeats.
const maxBeatFrequency = 60 * time.Second

// Heart tells the other instances that share the storage that this one runs, and finds out whether
// there are others. It also collects, on each beat, the percent-repaired metrics of the incremental
// schedules of every ACTIVE cluster, from every live node (in SIDECAR, from the local node only), and those nodes' compactions when other
// instances may not reach them.
//
// Java: Heart
type Heart struct {
	appCtx                  *AppContext
	metricsService          *MetricsService
	lastPercentRepairedBeat atomic.Int64 // epoch millis
	updatingNodeMetrics     atomic.Bool

	mu           sync.Mutex // Java's synchronized beat; guards lastBeat, closed and wg.Add
	lastBeat     time.Time
	closed       bool
	wg           sync.WaitGroup
	ctx          context.Context
	cancel       context.CancelFunc
	closeTimeout time.Duration
	closeOnce    sync.Once
	waitOnce     sync.Once
	waitDone     chan struct{}
}

// NewHeart returns a Heart whose heartbeat and percent-repaired beat are due at once.
//
// Java: Heart.create(context)
func NewHeart(appCtx *AppContext) *Heart {
	ctx, cancel := context.WithCancel(context.Background())
	h := &Heart{
		appCtx:         appCtx,
		metricsService: NewMetricsService(appCtx),
		ctx:            ctx,
		cancel:         cancel,
		closeTimeout:   heartCloseTimeout,
		waitDone:       make(chan struct{}),
		lastBeat:       appCtx.Clock.Now().Add(-time.Hour),
	}
	h.lastPercentRepairedBeat.Store(appCtx.Clock.Now().Add(-time.Hour).UnixMilli())
	return h
}

// Beat saves a heartbeat, when the storage is shared and the last one is old enough, then starts
// collecting the metrics in the background unless a collection is already running. When the
// heartbeat fails it returns the error and collects nothing.
//
// Java: Heart.beat
func (h *Heart) Beat(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	if err := h.saveHeartbeat(ctx); err != nil {
		return err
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
			if distributed, ok := storage.AsDistributed(h.appCtx.Storage); ok && h.appCtx.Config.DatacenterAvailability == config.DatacenterAvailabilitySidecar {
				if err := h.updateMetricsForLocalNode(h.ctx, distributed); err != nil {
					logging.For(heartLogger).Warn("Failed metric collection during heartbeat", "error", err)
				}
				return
			}
			clusters, err := h.appCtx.Storage.ClusterDao().GetClusters(h.ctx)
			if err != nil {
				logging.For(heartLogger).Error("Failed listing clusters for heartbeat", "error", err)
				return
			}
			h.updateMetricsForClusters(h.ctx, h.appCtx.ClusterFacade, clusters)
		}()
	}
	return nil
}

// saveHeartbeat tells the other instances that this one runs, at most once per maxBeatFrequency, and
// makes it distributed once it sees another.
//
// Java: the first part of Heart.beat
func (h *Heart) saveHeartbeat(ctx context.Context) error {
	distributed, ok := storage.AsDistributed(h.appCtx.Storage)
	now := h.appCtx.Clock.Now()
	if !ok || !h.lastBeat.Add(maxBeatFrequency).Before(now) {
		return nil
	}
	h.lastBeat = now
	if err := distributed.SaveHeartbeat(ctx); err != nil {
		return err
	}
	if h.appCtx.IsDistributed.Load() {
		return nil
	}
	running, err := distributed.CountRunningReapers(ctx)
	if err != nil {
		return err
	}
	if running > 1 {
		h.appCtx.IsDistributed.Store(true)
	}
	return nil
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

// updateMetricsForLocalNode collects the local node's percent repaired, when due, and its compactions.
//
// Java: the SIDECAR branch of Heart.updateMetricsForCollocatedModes
func (h *Heart) updateMetricsForLocalNode(ctx context.Context, distributed storage.Distributed) error {
	node := h.appCtx.LocalNode
	if h.percentRepairedDue() {
		if err := h.updatePercentRepairedForNode(ctx, node, core.Cluster{Name: node.ClusterName}); err != nil {
			return err
		}
		h.lastPercentRepairedBeat.Store(h.appCtx.Clock.Now().UnixMilli())
	}
	return h.metricsService.GrabAndStoreCompactionStats(ctx, distributed, node)
}

// percentRepairedDue reports whether PercentRepairedCheckIntervalMinutes have passed since the last check.
func (h *Heart) percentRepairedDue() bool {
	interval := time.Duration(h.appCtx.Config.PercentRepairedCheckIntervalMinutes) * time.Minute
	return h.canPerformBeat(&h.lastPercentRepairedBeat, interval.Milliseconds())
}

// updateMetricsForClusters collects the metrics of every live node of every ACTIVE cluster, one
// goroutine per cluster and per node, and returns when all are done: the compactions each time,
// percent repaired at most once per PercentRepairedCheckIntervalMinutes.
//
// Deviation (decision 2026-12-16): Java checks and sets the Heart-wide timestamp in each node's
// task, without synchronisation, so a node whose check comes after another node finished is
// skipped until the next interval. Go decides once per beat whether the check is due, collects
// every node, and sets the timestamp when all are done.
//
// Deviation (decision 2026-12-31): a node with more failed than successful connections is skipped,
// except when the check is due. Over HTTP Java's counters never get there (see httpproxy.Factory),
// so it tries every node at each beat; without the exception, a node that is back could stay
// skipped.
//
// Java: Heart.updateMetricsForClusters
func (h *Heart) updateMetricsForClusters(ctx context.Context, clusterFacade ClusterFacade, clusters []core.Cluster) {
	percentRepairedDue := h.percentRepairedDue()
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
				if !percentRepairedDue &&
					h.appCtx.ManagementConnectionFactory.GetHostConnectionCounters().GetSuccessfulConnections(hostname) < 0 {
					continue
				}
				node := core.Node{ClusterName: cluster.Name, Hostname: hostname}
				nodesWG.Go(func() {
					err := h.updateMetricsForNode(ctx, node)
					if err == nil && percentRepairedDue {
						err = h.updatePercentRepairedForNode(ctx, node, cluster)
					}
					if err != nil {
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

// updateMetricsForNode stores node's compactions for the instances that cannot reach it, if there may
// be any.
//
// Java: Heart.updateMetricsForNode
func (h *Heart) updateMetricsForNode(ctx context.Context, node core.Node) error {
	distributed, ok := storage.AsDistributed(h.appCtx.Storage)
	if !ok || !h.isDistributedAndCollocated() {
		return nil
	}
	return h.metricsService.GrabAndStoreCompactionStats(ctx, distributed, node)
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

// Java: Heart.isDistributedAndCollocated
func (h *Heart) isDistributedAndCollocated() bool {
	return h.appCtx.IsDistributed.Load() && h.appCtx.Config.DatacenterAvailability.IsInCollocatedMode()
}
