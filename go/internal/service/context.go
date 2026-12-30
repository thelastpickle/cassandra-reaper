package service

// AppContext ports io.cassandrareaper.AppContext, the engine's shared state.
//
// Java member                          | Go member                    | Notes
// reaperInstanceId (Uuids.timeBased()) | ReaperInstanceID             | core.NewTimeUUID().
// isRunning (AtomicBoolean, true)      | IsRunning                    | atomic.Bool, set true by NewAppContext.
// isDistributed                        | IsDistributed                | atomic.Bool. Set in SIDECAR mode at startup, else by Heart; never unset.
// storage                              | Storage                      | storage.Store.
// repairManager                        | RepairManager                | *RepairManager; RGO-25 ports the part RepairRunner calls, RGO-30 the rest.
// schedulingManager                    | SchedulingManager            | RepairRunCompletionListener, what the engine calls; *SchedulingManager satisfies it. Nil: calls skipped.
// managementConnectionFactory          | ManagementConnectionFactory  |
// config                               | Config                       |
// metricRegistry (new MetricRegistry)  | Metrics                      | metrics.NewNoop() until RGO-41's registry.
// localNodeAddress, getLocalNodeAddress| LocalNode                    | With the cluster, MetricsService.localClusterName in Java. The zero Node outside SIDECAR.
// REAPER_INSTANCE_ADDRESS              | (none yet)                   | Added with its first user.
// (ClusterFacade.create(context))      | ClusterFacade                | One facade built at wiring; Java creates one per use.
// (DateTime.now())                     | Clock                        | Injected so tests control time (porting rule 4).

import (
	"context"
	"math/big"
	"sync/atomic"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// Clock tells the current time; the engine reads it wherever Java calls DateTime.now() or
// System.currentTimeMillis(). testutil.FakeClock satisfies it.
type Clock interface {
	Now() time.Time
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// AppContext holds what the engine shares: configuration, storage, Management API access,
// metrics and the clock. Fields are set at wiring (RGO-43) or by tests, before use.
//
// Java: AppContext
type AppContext struct {
	ReaperInstanceID            core.UUID
	IsRunning                   atomic.Bool
	IsDistributed               atomic.Bool // several instances share Storage
	Config                      *config.Config
	Storage                     storage.Store
	ManagementConnectionFactory management.ConnectionFactory
	ClusterFacade               ClusterFacade
	Metrics                     metrics.Registry
	Clock                       Clock
	LocalNode                   core.Node // the local node and its cluster, in SIDECAR only
	RepairManager               *RepairManager
	SchedulingManager           RepairRunCompletionListener
}

// RepairRunCompletionListener is what the engine calls on Java's SchedulingManager;
// *SchedulingManager satisfies it. The interface is not named SchedulingManager because the
// concrete type carries Java's class name.
//
// Java: SchedulingManager (consumer-side interface)
type RepairRunCompletionListener interface {
	MaybeRegisterRepairRunCompleted(ctx context.Context, run core.RepairRun) error
}

// NewAppContext returns a running context with a new time-based instance id, a no-op metrics
// registry and the wall clock; the other fields are nil until set.
//
// Java: AppContext.<init>
func NewAppContext() *AppContext {
	a := &AppContext{ReaperInstanceID: core.NewTimeUUID(), Metrics: metrics.NewNoop(), Clock: wallClock{}}
	a.IsRunning.Store(true)
	return a
}

// ClusterFacade is what the engine needs of *management.ClusterFacade: every exported method,
// so engine tests can stub it with enginetest.FakeClusterFacade as Java tests mock or spy
// ClusterFacade. Engine code takes this interface, never the concrete type.
//
// Java: ClusterFacade (consumer-side interface; Java uses the class directly)
type ClusterFacade interface {
	ClearCaches()
	SnitchInfo() *management.EndpointSnitchInfo
	ConnectToManagementMechanism(ctx context.Context, cluster core.Cluster, endpoints []string) (management.CassandraManagementProxy, error)
	GetClusterName(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error)
	GetClusterNameForNode(ctx context.Context, node core.Node) (string, error)
	GetPartitioner(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error)
	GetLiveNodes(ctx context.Context, cluster core.Cluster) ([]string, error)
	GetLiveNodesEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) ([]string, error)
	GetNodesStatus(ctx context.Context, cluster core.Cluster) (view.NodesStatus, error)
	GetCassandraVersion(ctx context.Context, cluster core.Cluster) (string, error)
	GetCassandraVersionEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error)
	GetTokens(ctx context.Context, cluster core.Cluster) ([]*big.Int, error)
	GetRangeToEndpointMap(ctx context.Context, cluster core.Cluster, keyspace string) (management.RangeToEndpoints, error)
	GetTablesForKeyspace(ctx context.Context, cluster core.Cluster, keyspaceName string) ([]core.Table, error)
	ListTablesByKeyspace(ctx context.Context, cluster core.Cluster) (map[string][]string, error)
	GetKeyspaces(ctx context.Context, cluster core.Cluster) ([]string, error)
	GetEndpointToHostID(ctx context.Context, cluster core.Cluster) (map[string]string, error)
	TokenRangeToEndpoint(ctx context.Context, cluster core.Cluster, keyspace string, segment core.Segment) []string
	GetRangesForLocalEndpoint(ctx context.Context, cluster core.Cluster, keyspace string) ([]core.RingRange, error)
	GetDatacenter(ctx context.Context, cluster core.Cluster, endpoint string) (string, error)
	GetDatacenterForNode(ctx context.Context, node core.Node) (string, error)
	GetLocalEndpoint(ctx context.Context, node core.Node) (string, error)
	GetTokensByNode(ctx context.Context, cluster core.Cluster) (map[string][]string, error)
	ListActiveCompactions(ctx context.Context, cluster core.Cluster, node core.Node) (core.CompactionStats, error)
	ListCompactionStatsDirect(ctx context.Context, node core.Node) (core.CompactionStats, error)
	NodeIsDirectlyAccessible(nodeDc, node string) bool
	CollectPercentRepairedMetrics(ctx context.Context, node core.Node, keyspaceName string) ([]management.GenericMetric, error)
	Connect(ctx context.Context, cluster core.Cluster) (management.CassandraManagementProxy, error)
	ConnectEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) (management.CassandraManagementProxy, error)
	ConnectNode(ctx context.Context, node core.Node) (management.CassandraManagementProxy, error)
	ConnectNodeEndpoints(ctx context.Context, node core.Node, endpoints []string) (management.CassandraManagementProxy, error)
}

var _ ClusterFacade = (*management.ClusterFacade)(nil)
