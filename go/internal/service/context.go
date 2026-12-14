package service

import (
	"context"
	"math/big"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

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
