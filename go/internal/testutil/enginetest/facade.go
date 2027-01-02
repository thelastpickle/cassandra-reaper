package enginetest

import (
	"context"
	"math/big"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// FakeClusterFacade stands in for *management.ClusterFacade wherever the engine takes
// service.ClusterFacade: Java's mock(ClusterFacade.class) and spy(ClusterFacade.create(...)).
//
// Each method has a <Method>Fn field with the method's signature. A set Fn answers. Otherwise a
// non-nil Real answers (Mockito spy); with no Real the zero values answer (Mockito mock). Every
// call is recorded, ctx left out, for Calls and CallCount.
//
// Unlike a Mockito spy, Real's own internal calls do not come back through the fake: stubbing
// GetRangeToEndpointMapFn does not change what Real.TokenRangeToEndpoint reads. Stub the method
// the engine calls, or stub the FakeProxy behind Real.
//
// Set the fields before use; Stub changes them while other goroutines use the fake.
type FakeClusterFacade struct {
	// Real answers every method whose Fn is nil; nil means zero values.
	Real *management.ClusterFacade

	ClearCachesFn                   func()
	SnitchInfoFn                    func() *management.EndpointSnitchInfo
	ConnectToManagementMechanismFn  func(ctx context.Context, cluster core.Cluster, endpoints []string) (management.CassandraManagementProxy, error)
	GetClusterNameFn                func(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error)
	GetClusterNameForNodeFn         func(ctx context.Context, node core.Node) (string, error)
	GetPartitionerFn                func(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error)
	GetLiveNodesFn                  func(ctx context.Context, cluster core.Cluster) ([]string, error)
	GetLiveNodesEndpointsFn         func(ctx context.Context, cluster core.Cluster, endpoints []string) ([]string, error)
	GetNodesStatusFn                func(ctx context.Context, cluster core.Cluster) (view.NodesStatus, error)
	GetCassandraVersionFn           func(ctx context.Context, cluster core.Cluster) (string, error)
	GetCassandraVersionEndpointsFn  func(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error)
	GetTokensFn                     func(ctx context.Context, cluster core.Cluster) ([]*big.Int, error)
	GetRangeToEndpointMapFn         func(ctx context.Context, cluster core.Cluster, keyspace string) (management.RangeToEndpoints, error)
	GetTablesForKeyspaceFn          func(ctx context.Context, cluster core.Cluster, keyspaceName string) ([]core.Table, error)
	ListTablesByKeyspaceFn          func(ctx context.Context, cluster core.Cluster) (map[string][]string, error)
	GetKeyspacesFn                  func(ctx context.Context, cluster core.Cluster) ([]string, error)
	GetEndpointToHostIDFn           func(ctx context.Context, cluster core.Cluster) (map[string]string, error)
	TokenRangeToEndpointFn          func(ctx context.Context, cluster core.Cluster, keyspace string, segment core.Segment) []string
	GetRangesForLocalEndpointFn     func(ctx context.Context, cluster core.Cluster, keyspace string) ([]core.RingRange, error)
	GetDatacenterFn                 func(ctx context.Context, cluster core.Cluster, endpoint string) (string, error)
	GetDatacenterForNodeFn          func(ctx context.Context, node core.Node) (string, error)
	GetLocalEndpointFn              func(ctx context.Context, node core.Node) (string, error)
	GetTokensByNodeFn               func(ctx context.Context, cluster core.Cluster) (map[string][]string, error)
	ListActiveCompactionsFn         func(ctx context.Context, cluster core.Cluster, node core.Node) (core.CompactionStats, error)
	ListCompactionStatsDirectFn     func(ctx context.Context, node core.Node) (core.CompactionStats, error)
	NodeIsDirectlyAccessibleFn      func(nodeDc, node string) bool
	CollectPercentRepairedMetricsFn func(ctx context.Context, node core.Node, keyspaceName string) ([]management.GenericMetric, error)
	ConnectFn                       func(ctx context.Context, cluster core.Cluster) (management.CassandraManagementProxy, error)
	ConnectEndpointsFn              func(ctx context.Context, cluster core.Cluster, endpoints []string) (management.CassandraManagementProxy, error)
	ConnectNodeFn                   func(ctx context.Context, node core.Node) (management.CassandraManagementProxy, error)
	ConnectNodeEndpointsFn          func(ctx context.Context, node core.Node, endpoints []string) (management.CassandraManagementProxy, error)
	mu                              sync.Mutex
	calls                           []Call
	snitch                          *management.EndpointSnitchInfo
}

// Stub runs set with the fake's lock held, so set may change fields while other goroutines use
// the fake.
func (f *FakeClusterFacade) Stub(set func(f *FakeClusterFacade)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	set(f)
}

// begin records a call and returns with f.mu held; the caller reads its Fn and unlocks.
func (f *FakeClusterFacade) begin(method string, args ...any) {
	f.mu.Lock()
	f.calls = append(f.calls, Call{Method: method, Args: args})
}

// Calls returns the recorded calls of method, in call order.
func (f *FakeClusterFacade) Calls(method string) []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return callsOf(f.calls, method)
}

// CallCount returns how many times method was called.
func (f *FakeClusterFacade) CallCount(method string) int { return len(f.Calls(method)) }

// ClearCaches calls ClearCachesFn, else Real.ClearCaches, else does nothing.
func (f *FakeClusterFacade) ClearCaches() {
	f.begin("ClearCaches")
	fn, r := f.ClearCachesFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		fn()
	case r != nil:
		r.ClearCaches()
	}
}

// SnitchInfo answers SnitchInfoFn, else Real.SnitchInfo, else one EndpointSnitchInfo the fake
// owns.
func (f *FakeClusterFacade) SnitchInfo() *management.EndpointSnitchInfo {
	f.begin("SnitchInfo")
	fn, r := f.SnitchInfoFn, f.Real
	if fn == nil && r == nil && f.snitch == nil {
		f.snitch = management.NewEndpointSnitchInfo()
	}
	own := f.snitch
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn()
	case r != nil:
		return r.SnitchInfo()
	}
	return own
}

// ConnectToManagementMechanism answers ConnectToManagementMechanismFn, else Real.ConnectToManagementMechanism, else nil, nil.
func (f *FakeClusterFacade) ConnectToManagementMechanism(ctx context.Context, cluster core.Cluster, endpoints []string) (management.CassandraManagementProxy, error) {
	f.begin("ConnectToManagementMechanism", cluster, endpoints)
	fn, r := f.ConnectToManagementMechanismFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, endpoints)
	case r != nil:
		return r.ConnectToManagementMechanism(ctx, cluster, endpoints)
	}
	return nil, nil
}

// GetClusterName answers GetClusterNameFn, else Real.GetClusterName, else "", nil.
func (f *FakeClusterFacade) GetClusterName(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error) {
	f.begin("GetClusterName", cluster, endpoints)
	fn, r := f.GetClusterNameFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, endpoints)
	case r != nil:
		return r.GetClusterName(ctx, cluster, endpoints)
	}
	return "", nil
}

// GetClusterNameForNode answers GetClusterNameForNodeFn, else Real.GetClusterNameForNode, else "", nil.
func (f *FakeClusterFacade) GetClusterNameForNode(ctx context.Context, node core.Node) (string, error) {
	f.begin("GetClusterNameForNode", node)
	fn, r := f.GetClusterNameForNodeFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, node)
	case r != nil:
		return r.GetClusterNameForNode(ctx, node)
	}
	return "", nil
}

// GetPartitioner answers GetPartitionerFn, else Real.GetPartitioner, else "", nil.
func (f *FakeClusterFacade) GetPartitioner(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error) {
	f.begin("GetPartitioner", cluster, endpoints)
	fn, r := f.GetPartitionerFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, endpoints)
	case r != nil:
		return r.GetPartitioner(ctx, cluster, endpoints)
	}
	return "", nil
}

// GetLiveNodes answers GetLiveNodesFn, else Real.GetLiveNodes, else nil, nil.
func (f *FakeClusterFacade) GetLiveNodes(ctx context.Context, cluster core.Cluster) ([]string, error) {
	f.begin("GetLiveNodes", cluster)
	fn, r := f.GetLiveNodesFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.GetLiveNodes(ctx, cluster)
	}
	return nil, nil
}

// GetLiveNodesEndpoints answers GetLiveNodesEndpointsFn, else Real.GetLiveNodesEndpoints, else nil, nil.
func (f *FakeClusterFacade) GetLiveNodesEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) ([]string, error) {
	f.begin("GetLiveNodesEndpoints", cluster, endpoints)
	fn, r := f.GetLiveNodesEndpointsFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, endpoints)
	case r != nil:
		return r.GetLiveNodesEndpoints(ctx, cluster, endpoints)
	}
	return nil, nil
}

// GetNodesStatus answers GetNodesStatusFn, else Real.GetNodesStatus, else view.NodesStatus{}, nil.
func (f *FakeClusterFacade) GetNodesStatus(ctx context.Context, cluster core.Cluster) (view.NodesStatus, error) {
	f.begin("GetNodesStatus", cluster)
	fn, r := f.GetNodesStatusFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.GetNodesStatus(ctx, cluster)
	}
	return view.NodesStatus{}, nil
}

// GetCassandraVersion answers GetCassandraVersionFn, else Real.GetCassandraVersion, else "", nil.
func (f *FakeClusterFacade) GetCassandraVersion(ctx context.Context, cluster core.Cluster) (string, error) {
	f.begin("GetCassandraVersion", cluster)
	fn, r := f.GetCassandraVersionFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.GetCassandraVersion(ctx, cluster)
	}
	return "", nil
}

// GetCassandraVersionEndpoints answers GetCassandraVersionEndpointsFn, else Real.GetCassandraVersionEndpoints, else "", nil.
func (f *FakeClusterFacade) GetCassandraVersionEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error) {
	f.begin("GetCassandraVersionEndpoints", cluster, endpoints)
	fn, r := f.GetCassandraVersionEndpointsFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, endpoints)
	case r != nil:
		return r.GetCassandraVersionEndpoints(ctx, cluster, endpoints)
	}
	return "", nil
}

// GetTokens answers GetTokensFn, else Real.GetTokens, else nil, nil.
func (f *FakeClusterFacade) GetTokens(ctx context.Context, cluster core.Cluster) ([]*big.Int, error) {
	f.begin("GetTokens", cluster)
	fn, r := f.GetTokensFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.GetTokens(ctx, cluster)
	}
	return nil, nil
}

// GetRangeToEndpointMap answers GetRangeToEndpointMapFn, else Real.GetRangeToEndpointMap, else nil, nil.
func (f *FakeClusterFacade) GetRangeToEndpointMap(ctx context.Context, cluster core.Cluster, keyspace string) (management.RangeToEndpoints, error) {
	f.begin("GetRangeToEndpointMap", cluster, keyspace)
	fn, r := f.GetRangeToEndpointMapFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, keyspace)
	case r != nil:
		return r.GetRangeToEndpointMap(ctx, cluster, keyspace)
	}
	return nil, nil
}

// GetTablesForKeyspace answers GetTablesForKeyspaceFn, else Real.GetTablesForKeyspace, else nil, nil.
func (f *FakeClusterFacade) GetTablesForKeyspace(ctx context.Context, cluster core.Cluster, keyspaceName string) ([]core.Table, error) {
	f.begin("GetTablesForKeyspace", cluster, keyspaceName)
	fn, r := f.GetTablesForKeyspaceFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, keyspaceName)
	case r != nil:
		return r.GetTablesForKeyspace(ctx, cluster, keyspaceName)
	}
	return nil, nil
}

// ListTablesByKeyspace answers ListTablesByKeyspaceFn, else Real.ListTablesByKeyspace, else nil, nil.
func (f *FakeClusterFacade) ListTablesByKeyspace(ctx context.Context, cluster core.Cluster) (map[string][]string, error) {
	f.begin("ListTablesByKeyspace", cluster)
	fn, r := f.ListTablesByKeyspaceFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.ListTablesByKeyspace(ctx, cluster)
	}
	return nil, nil
}

// GetKeyspaces answers GetKeyspacesFn, else Real.GetKeyspaces, else nil, nil.
func (f *FakeClusterFacade) GetKeyspaces(ctx context.Context, cluster core.Cluster) ([]string, error) {
	f.begin("GetKeyspaces", cluster)
	fn, r := f.GetKeyspacesFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.GetKeyspaces(ctx, cluster)
	}
	return nil, nil
}

// GetEndpointToHostID answers GetEndpointToHostIDFn, else Real.GetEndpointToHostID, else nil, nil.
func (f *FakeClusterFacade) GetEndpointToHostID(ctx context.Context, cluster core.Cluster) (map[string]string, error) {
	f.begin("GetEndpointToHostID", cluster)
	fn, r := f.GetEndpointToHostIDFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.GetEndpointToHostID(ctx, cluster)
	}
	return nil, nil
}

// TokenRangeToEndpoint answers TokenRangeToEndpointFn, else Real.TokenRangeToEndpoint, else nil.
func (f *FakeClusterFacade) TokenRangeToEndpoint(ctx context.Context, cluster core.Cluster, keyspace string, segment core.Segment) []string {
	f.begin("TokenRangeToEndpoint", cluster, keyspace, segment)
	fn, r := f.TokenRangeToEndpointFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, keyspace, segment)
	case r != nil:
		return r.TokenRangeToEndpoint(ctx, cluster, keyspace, segment)
	}
	return nil
}

// GetRangesForLocalEndpoint answers GetRangesForLocalEndpointFn, else Real.GetRangesForLocalEndpoint, else nil, nil.
func (f *FakeClusterFacade) GetRangesForLocalEndpoint(ctx context.Context, cluster core.Cluster, keyspace string) ([]core.RingRange, error) {
	f.begin("GetRangesForLocalEndpoint", cluster, keyspace)
	fn, r := f.GetRangesForLocalEndpointFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, keyspace)
	case r != nil:
		return r.GetRangesForLocalEndpoint(ctx, cluster, keyspace)
	}
	return nil, nil
}

// GetDatacenter answers GetDatacenterFn, else Real.GetDatacenter, else "", nil.
func (f *FakeClusterFacade) GetDatacenter(ctx context.Context, cluster core.Cluster, endpoint string) (string, error) {
	f.begin("GetDatacenter", cluster, endpoint)
	fn, r := f.GetDatacenterFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, endpoint)
	case r != nil:
		return r.GetDatacenter(ctx, cluster, endpoint)
	}
	return "", nil
}

// GetDatacenterForNode answers GetDatacenterForNodeFn, else Real.GetDatacenterForNode, else "", nil.
func (f *FakeClusterFacade) GetDatacenterForNode(ctx context.Context, node core.Node) (string, error) {
	f.begin("GetDatacenterForNode", node)
	fn, r := f.GetDatacenterForNodeFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, node)
	case r != nil:
		return r.GetDatacenterForNode(ctx, node)
	}
	return "", nil
}

// GetLocalEndpoint answers GetLocalEndpointFn, else Real.GetLocalEndpoint, else "", nil.
func (f *FakeClusterFacade) GetLocalEndpoint(ctx context.Context, node core.Node) (string, error) {
	f.begin("GetLocalEndpoint", node)
	fn, r := f.GetLocalEndpointFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, node)
	case r != nil:
		return r.GetLocalEndpoint(ctx, node)
	}
	return "", nil
}

// GetTokensByNode answers GetTokensByNodeFn, else Real.GetTokensByNode, else nil, nil.
func (f *FakeClusterFacade) GetTokensByNode(ctx context.Context, cluster core.Cluster) (map[string][]string, error) {
	f.begin("GetTokensByNode", cluster)
	fn, r := f.GetTokensByNodeFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.GetTokensByNode(ctx, cluster)
	}
	return nil, nil
}

// ListActiveCompactions answers ListActiveCompactionsFn, else Real.ListActiveCompactions, else core.CompactionStats{}, nil.
func (f *FakeClusterFacade) ListActiveCompactions(ctx context.Context, cluster core.Cluster, node core.Node) (core.CompactionStats, error) {
	f.begin("ListActiveCompactions", cluster, node)
	fn, r := f.ListActiveCompactionsFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, node)
	case r != nil:
		return r.ListActiveCompactions(ctx, cluster, node)
	}
	return core.CompactionStats{}, nil
}

// ListCompactionStatsDirect answers ListCompactionStatsDirectFn, else Real.ListCompactionStatsDirect, else core.CompactionStats{}, nil.
func (f *FakeClusterFacade) ListCompactionStatsDirect(ctx context.Context, node core.Node) (core.CompactionStats, error) {
	f.begin("ListCompactionStatsDirect", node)
	fn, r := f.ListCompactionStatsDirectFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, node)
	case r != nil:
		return r.ListCompactionStatsDirect(ctx, node)
	}
	return core.CompactionStats{}, nil
}

// NodeIsDirectlyAccessible answers NodeIsDirectlyAccessibleFn, else Real.NodeIsDirectlyAccessible, else false.
func (f *FakeClusterFacade) NodeIsDirectlyAccessible(nodeDc, node string) bool {
	f.begin("NodeIsDirectlyAccessible", nodeDc, node)
	fn, r := f.NodeIsDirectlyAccessibleFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(nodeDc, node)
	case r != nil:
		return r.NodeIsDirectlyAccessible(nodeDc, node)
	}
	return false
}

// CollectPercentRepairedMetrics answers CollectPercentRepairedMetricsFn, else Real.CollectPercentRepairedMetrics, else nil, nil.
func (f *FakeClusterFacade) CollectPercentRepairedMetrics(ctx context.Context, node core.Node, keyspaceName string) ([]management.GenericMetric, error) {
	f.begin("CollectPercentRepairedMetrics", node, keyspaceName)
	fn, r := f.CollectPercentRepairedMetricsFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, node, keyspaceName)
	case r != nil:
		return r.CollectPercentRepairedMetrics(ctx, node, keyspaceName)
	}
	return nil, nil
}

// Connect answers ConnectFn, else Real.Connect, else nil, nil.
func (f *FakeClusterFacade) Connect(ctx context.Context, cluster core.Cluster) (management.CassandraManagementProxy, error) {
	f.begin("Connect", cluster)
	fn, r := f.ConnectFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster)
	case r != nil:
		return r.Connect(ctx, cluster)
	}
	return nil, nil
}

// ConnectEndpoints answers ConnectEndpointsFn, else Real.ConnectEndpoints, else nil, nil.
func (f *FakeClusterFacade) ConnectEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) (management.CassandraManagementProxy, error) {
	f.begin("ConnectEndpoints", cluster, endpoints)
	fn, r := f.ConnectEndpointsFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, cluster, endpoints)
	case r != nil:
		return r.ConnectEndpoints(ctx, cluster, endpoints)
	}
	return nil, nil
}

// ConnectNode answers ConnectNodeFn, else Real.ConnectNode, else nil, nil.
func (f *FakeClusterFacade) ConnectNode(ctx context.Context, node core.Node) (management.CassandraManagementProxy, error) {
	f.begin("ConnectNode", node)
	fn, r := f.ConnectNodeFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, node)
	case r != nil:
		return r.ConnectNode(ctx, node)
	}
	return nil, nil
}

// ConnectNodeEndpoints answers ConnectNodeEndpointsFn, else Real.ConnectNodeEndpoints, else nil, nil.
func (f *FakeClusterFacade) ConnectNodeEndpoints(ctx context.Context, node core.Node, endpoints []string) (management.CassandraManagementProxy, error) {
	f.begin("ConnectNodeEndpoints", node, endpoints)
	fn, r := f.ConnectNodeEndpointsFn, f.Real
	f.mu.Unlock()
	switch {
	case fn != nil:
		return fn(ctx, node, endpoints)
	case r != nil:
		return r.ConnectNodeEndpoints(ctx, node, endpoints)
	}
	return nil, nil
}
