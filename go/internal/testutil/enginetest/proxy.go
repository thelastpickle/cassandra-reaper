package enginetest

import (
	"context"
	"math/big"
	"slices"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// Call is one recorded call: the method name and its arguments, ctx left out.
type Call struct {
	Method string
	Args   []any
}

// FakeProxy is a management.CassandraManagementProxy and management.MetricsProxyProvider for
// tests: Java's mock(ICassandraManagementProxy.class).
//
// Each method has a <Method>Fn field with the method's signature. A nil Fn answers zero values
// (Mockito's default answer), except GetHost, which answers Host. Every call is recorded, ctx
// left out, for Calls and CallCount. TriggerRepair captures its handler so the test can push
// notifications with Notify, as Java tests call handler.handle from a Mockito Answer.
//
// Set the Fn fields before the proxy is used. To change one while other goroutines use the
// proxy, use Stub, which holds the proxy's lock. FakeProxy is otherwise safe for concurrent use.
type FakeProxy struct {
	Host string

	GetHostFn                   func() string
	GetUntranslatedHostFn       func(ctx context.Context) (string, error)
	GetTokensFn                 func(ctx context.Context) []*big.Int
	GetRangeToEndpointMapFn     func(ctx context.Context, keyspace string) (management.RangeToEndpoints, error)
	GetLocalEndpointFn          func(ctx context.Context) (string, error)
	GetEndpointToHostIDFn       func(ctx context.Context) map[string]string
	GetPartitionerFn            func(ctx context.Context) (string, error)
	GetClusterNameFn            func(ctx context.Context) string
	GetKeyspacesFn              func(ctx context.Context) []string
	GetTablesForKeyspaceFn      func(ctx context.Context, keyspace string) ([]core.Table, error)
	ListTablesByKeyspaceFn      func(ctx context.Context) (map[string][]string, error)
	GetCassandraVersionFn       func(ctx context.Context) string
	GetLiveNodesFn              func(ctx context.Context) ([]string, error)
	GetNodesStatusFn            func(ctx context.Context) (view.NodesStatus, error)
	GetDatacenterFn             func(ctx context.Context, host string) (string, error)
	GetTokenToEndpointMapFn     func(ctx context.Context) map[string]string
	GetPendingCompactionsFn     func(ctx context.Context) (int, error)
	GetCompactionsFn            func(ctx context.Context) []map[string]string
	IsRepairRunningFn           func(ctx context.Context) (bool, error)
	CancelAllRepairsFn          func(ctx context.Context)
	ClearSnapshotFn             func(ctx context.Context, snapshotName string, keyspaces ...string) error
	TriggerRepairFn             func(ctx context.Context, keyspace string, repairParallelism core.RepairParallelism, columnFamilies []string, repairType core.RepairType, datacenters []string, handler management.RepairStatusHandler, associatedTokens []core.RingRange, repairThreadCount int) (int, error)
	RemoveRepairStatusHandlerFn func(repairNo int)
	// MetricsProxyFn answers MetricsProxy; nil answers an empty FakeMetricsProxy.
	MetricsProxyFn func(node core.Node) management.MetricsProxy

	mu       sync.Mutex
	calls    []Call
	lastNo   int
	handlers map[int]management.RepairStatusHandler
}

var (
	_ management.CassandraManagementProxy = (*FakeProxy)(nil)
	_ management.MetricsProxyProvider     = (*FakeProxy)(nil)
)

// NewFakeProxy returns a proxy for host with no answers set.
func NewFakeProxy(host string) *FakeProxy {
	return &FakeProxy{Host: host, handlers: map[int]management.RepairStatusHandler{}}
}

// Stub runs set with the proxy's lock held, so set may change Fn fields while other goroutines
// use the proxy: Java's when(...).thenReturn(...) in the middle of a test.
func (p *FakeProxy) Stub(set func(p *FakeProxy)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	set(p)
}

// begin records a call and returns with p.mu held; the caller reads its Fn and unlocks.
func (p *FakeProxy) begin(method string, args ...any) {
	p.mu.Lock()
	p.calls = append(p.calls, Call{Method: method, Args: args})
}

// Calls returns the recorded calls of method, in call order: Mockito's ArgumentCaptor.
func (p *FakeProxy) Calls(method string) []Call {
	p.mu.Lock()
	defer p.mu.Unlock()
	return callsOf(p.calls, method)
}

// CallCount returns how many times method was called: verify(proxy, times(n)).
func (p *FakeProxy) CallCount(method string) int { return len(p.Calls(method)) }

func callsOf(calls []Call, method string) []Call {
	var out []Call
	for _, c := range calls {
		if c.Method == method {
			out = append(out, Call{Method: c.Method, Args: slices.Clone(c.Args)})
		}
	}
	return out
}

// Handler returns the handler TriggerRepair captured for repairNo, nil when there is none or it
// was removed.
func (p *FakeProxy) Handler(repairNo int) management.RepairStatusHandler {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.handlers[repairNo]
}

// Notify calls repairNo's handler synchronously with &progress, message and this proxy, as the
// real proxy's notification poller does. It is recorded as a "Notify" call, and does nothing
// else when no handler is registered for repairNo.
func (p *FakeProxy) Notify(repairNo int, progress management.ProgressEventType, message string) {
	p.begin("Notify", repairNo, progress, message)
	h := p.handlers[repairNo]
	p.mu.Unlock()
	if h != nil {
		h.Handle(repairNo, &progress, message, p)
	}
}

// GetHost answers GetHostFn, else Host.
func (p *FakeProxy) GetHost() string {
	p.begin("GetHost")
	fn, host := p.GetHostFn, p.Host
	p.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return host
}

// GetUntranslatedHost answers GetUntranslatedHostFn, else "", nil.
func (p *FakeProxy) GetUntranslatedHost(ctx context.Context) (string, error) {
	p.begin("GetUntranslatedHost")
	fn := p.GetUntranslatedHostFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return "", nil
}

// GetTokens answers GetTokensFn, else nil.
func (p *FakeProxy) GetTokens(ctx context.Context) []*big.Int {
	p.begin("GetTokens")
	fn := p.GetTokensFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// GetRangeToEndpointMap answers GetRangeToEndpointMapFn, else nil, nil.
func (p *FakeProxy) GetRangeToEndpointMap(ctx context.Context, keyspace string) (management.RangeToEndpoints, error) {
	p.begin("GetRangeToEndpointMap", keyspace)
	fn := p.GetRangeToEndpointMapFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, keyspace)
	}
	return nil, nil
}

// GetLocalEndpoint answers GetLocalEndpointFn, else "", nil.
func (p *FakeProxy) GetLocalEndpoint(ctx context.Context) (string, error) {
	p.begin("GetLocalEndpoint")
	fn := p.GetLocalEndpointFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return "", nil
}

// GetEndpointToHostID answers GetEndpointToHostIDFn, else nil.
func (p *FakeProxy) GetEndpointToHostID(ctx context.Context) map[string]string {
	p.begin("GetEndpointToHostID")
	fn := p.GetEndpointToHostIDFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// GetPartitioner answers GetPartitionerFn, else "", nil.
func (p *FakeProxy) GetPartitioner(ctx context.Context) (string, error) {
	p.begin("GetPartitioner")
	fn := p.GetPartitionerFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return "", nil
}

// GetClusterName answers GetClusterNameFn, else "".
func (p *FakeProxy) GetClusterName(ctx context.Context) string {
	p.begin("GetClusterName")
	fn := p.GetClusterNameFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return ""
}

// GetKeyspaces answers GetKeyspacesFn, else nil.
func (p *FakeProxy) GetKeyspaces(ctx context.Context) []string {
	p.begin("GetKeyspaces")
	fn := p.GetKeyspacesFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// GetTablesForKeyspace answers GetTablesForKeyspaceFn, else nil, nil.
func (p *FakeProxy) GetTablesForKeyspace(ctx context.Context, keyspace string) ([]core.Table, error) {
	p.begin("GetTablesForKeyspace", keyspace)
	fn := p.GetTablesForKeyspaceFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, keyspace)
	}
	return nil, nil
}

// ListTablesByKeyspace answers ListTablesByKeyspaceFn, else nil, nil.
func (p *FakeProxy) ListTablesByKeyspace(ctx context.Context) (map[string][]string, error) {
	p.begin("ListTablesByKeyspace")
	fn := p.ListTablesByKeyspaceFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil, nil
}

// GetCassandraVersion answers GetCassandraVersionFn, else "".
func (p *FakeProxy) GetCassandraVersion(ctx context.Context) string {
	p.begin("GetCassandraVersion")
	fn := p.GetCassandraVersionFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return ""
}

// GetLiveNodes answers GetLiveNodesFn, else nil, nil.
func (p *FakeProxy) GetLiveNodes(ctx context.Context) ([]string, error) {
	p.begin("GetLiveNodes")
	fn := p.GetLiveNodesFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil, nil
}

// GetNodesStatus answers GetNodesStatusFn, else the zero NodesStatus, nil.
func (p *FakeProxy) GetNodesStatus(ctx context.Context) (view.NodesStatus, error) {
	p.begin("GetNodesStatus")
	fn := p.GetNodesStatusFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return view.NodesStatus{}, nil
}

// GetDatacenter answers GetDatacenterFn, else "", nil.
func (p *FakeProxy) GetDatacenter(ctx context.Context, host string) (string, error) {
	p.begin("GetDatacenter", host)
	fn := p.GetDatacenterFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, host)
	}
	return "", nil
}

// GetTokenToEndpointMap answers GetTokenToEndpointMapFn, else nil.
func (p *FakeProxy) GetTokenToEndpointMap(ctx context.Context) map[string]string {
	p.begin("GetTokenToEndpointMap")
	fn := p.GetTokenToEndpointMapFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// GetPendingCompactions answers GetPendingCompactionsFn, else 0, nil.
func (p *FakeProxy) GetPendingCompactions(ctx context.Context) (int, error) {
	p.begin("GetPendingCompactions")
	fn := p.GetPendingCompactionsFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return 0, nil
}

// GetCompactions answers GetCompactionsFn, else nil.
func (p *FakeProxy) GetCompactions(ctx context.Context) []map[string]string {
	p.begin("GetCompactions")
	fn := p.GetCompactionsFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// IsRepairRunning answers IsRepairRunningFn, else false, nil (Mockito's default; the real HTTP
// proxy always answers true).
func (p *FakeProxy) IsRepairRunning(ctx context.Context) (bool, error) {
	p.begin("IsRepairRunning")
	fn := p.IsRepairRunningFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return false, nil
}

// CancelAllRepairs calls CancelAllRepairsFn when set.
func (p *FakeProxy) CancelAllRepairs(ctx context.Context) {
	p.begin("CancelAllRepairs")
	fn := p.CancelAllRepairsFn
	p.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
}

// ClearSnapshot answers ClearSnapshotFn, else nil. The recorded args are snapshotName, then
// keyspaces as one []string.
func (p *FakeProxy) ClearSnapshot(ctx context.Context, snapshotName string, keyspaces ...string) error {
	p.begin("ClearSnapshot", snapshotName, keyspaces)
	fn := p.ClearSnapshotFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, snapshotName, keyspaces...)
	}
	return nil
}

// TriggerRepair answers TriggerRepairFn, else 1, 2, 3… for successive calls on this proxy. On
// success it captures handler under the returned number for Handler and Notify. The recorded
// args are every parameter after ctx, in order.
func (p *FakeProxy) TriggerRepair(ctx context.Context, keyspace string, repairParallelism core.RepairParallelism,
	columnFamilies []string, repairType core.RepairType, datacenters []string,
	handler management.RepairStatusHandler, associatedTokens []core.RingRange, repairThreadCount int) (int, error) {
	p.begin("TriggerRepair", keyspace, repairParallelism, columnFamilies, repairType, datacenters,
		handler, associatedTokens, repairThreadCount)
	fn := p.TriggerRepairFn
	p.mu.Unlock()
	var no int
	if fn != nil {
		var err error
		if no, err = fn(ctx, keyspace, repairParallelism, columnFamilies, repairType, datacenters,
			handler, associatedTokens, repairThreadCount); err != nil {
			return no, err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if fn == nil {
		p.lastNo++
		no = p.lastNo
	}
	p.handlers[no] = handler
	return no, nil
}

// RemoveRepairStatusHandler forgets repairNo's handler, then calls RemoveRepairStatusHandlerFn
// when set.
func (p *FakeProxy) RemoveRepairStatusHandler(repairNo int) {
	p.begin("RemoveRepairStatusHandler", repairNo)
	delete(p.handlers, repairNo)
	fn := p.RemoveRepairStatusHandlerFn
	p.mu.Unlock()
	if fn != nil {
		fn(repairNo)
	}
}

// MetricsProxy answers MetricsProxyFn, else an empty FakeMetricsProxy.
func (p *FakeProxy) MetricsProxy(node core.Node) management.MetricsProxy {
	p.begin("MetricsProxy", node)
	fn := p.MetricsProxyFn
	p.mu.Unlock()
	if fn != nil {
		return fn(node)
	}
	return &FakeMetricsProxy{}
}

// FakeMetricsProxy is a management.MetricsProxy whose answers are funcs; a nil func answers
// nil, nil. Set the funcs before use.
type FakeMetricsProxy struct {
	CollectTpPendingTasksFn         func(ctx context.Context) ([]management.GenericMetric, error)
	CollectPercentRepairedMetricsFn func(ctx context.Context, keyspaceName string) ([]management.GenericMetric, error)
}

var _ management.MetricsProxy = (*FakeMetricsProxy)(nil)

// CollectTpPendingTasks answers CollectTpPendingTasksFn, else nil, nil.
func (m *FakeMetricsProxy) CollectTpPendingTasks(ctx context.Context) ([]management.GenericMetric, error) {
	if m.CollectTpPendingTasksFn != nil {
		return m.CollectTpPendingTasksFn(ctx)
	}
	return nil, nil
}

// CollectPercentRepairedMetrics answers CollectPercentRepairedMetricsFn, else nil, nil.
func (m *FakeMetricsProxy) CollectPercentRepairedMetrics(ctx context.Context, keyspaceName string) ([]management.GenericMetric, error) {
	if m.CollectPercentRepairedMetricsFn != nil {
		return m.CollectPercentRepairedMetricsFn(ctx, keyspaceName)
	}
	return nil, nil
}
