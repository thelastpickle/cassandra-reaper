package management

import (
	"context"
	"math/big"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// scriptedProxy is a CassandraManagementProxy whose answers are fields. Calls to methods not
// overridden here panic through the nil embedded interface. It counts calls by method name.
type scriptedProxy struct {
	CassandraManagementProxy

	host             string
	untranslated     string
	untranslatedErr  error
	clusterName      string
	partitioner      string
	partitionerErr   error
	liveNodes        []string
	liveNodesErr     error
	nodesStatus      view.NodesStatus
	version          string
	tokens           []*big.Int
	rangeMap         RangeToEndpoints
	rangeMapErr      error
	tables           []core.Table
	tablesErr        error
	tablesByKs       map[string][]string
	keyspaces        []string
	hostIDs          map[string]string
	localEndpoint    string
	localEndpointErr error
	datacenters      map[string]string
	datacenterErr    error
	tokenToEndpoint  map[string]string
	pending          int
	pendingErr       error
	compactions      []map[string]string

	mu    sync.Mutex
	calls map[string]int
}

func (p *scriptedProxy) count(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.calls == nil {
		p.calls = map[string]int{}
	}
	p.calls[name]++
}

func (p *scriptedProxy) callCount(name string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[name]
}

func (p *scriptedProxy) GetHost() string { return p.host }
func (p *scriptedProxy) GetUntranslatedHost(context.Context) (string, error) {
	p.count("GetUntranslatedHost")
	return p.untranslated, p.untranslatedErr
}
func (p *scriptedProxy) GetClusterName(context.Context) string {
	p.count("GetClusterName")
	return p.clusterName
}
func (p *scriptedProxy) GetPartitioner(context.Context) (string, error) {
	p.count("GetPartitioner")
	return p.partitioner, p.partitionerErr
}
func (p *scriptedProxy) GetLiveNodes(context.Context) ([]string, error) {
	p.count("GetLiveNodes")
	return p.liveNodes, p.liveNodesErr
}
func (p *scriptedProxy) GetNodesStatus(context.Context) (view.NodesStatus, error) {
	p.count("GetNodesStatus")
	return p.nodesStatus, nil
}
func (p *scriptedProxy) GetCassandraVersion(context.Context) string {
	p.count("GetCassandraVersion")
	return p.version
}
func (p *scriptedProxy) GetTokens(context.Context) []*big.Int {
	p.count("GetTokens")
	return p.tokens
}
func (p *scriptedProxy) GetRangeToEndpointMap(context.Context, string) (RangeToEndpoints, error) {
	p.count("GetRangeToEndpointMap")
	return p.rangeMap, p.rangeMapErr
}
func (p *scriptedProxy) GetTablesForKeyspace(context.Context, string) ([]core.Table, error) {
	p.count("GetTablesForKeyspace")
	return p.tables, p.tablesErr
}
func (p *scriptedProxy) ListTablesByKeyspace(context.Context) (map[string][]string, error) {
	p.count("ListTablesByKeyspace")
	return p.tablesByKs, nil
}
func (p *scriptedProxy) GetKeyspaces(context.Context) []string {
	p.count("GetKeyspaces")
	return p.keyspaces
}
func (p *scriptedProxy) GetEndpointToHostID(context.Context) map[string]string {
	p.count("GetEndpointToHostID")
	return p.hostIDs
}
func (p *scriptedProxy) GetLocalEndpoint(context.Context) (string, error) {
	p.count("GetLocalEndpoint")
	return p.localEndpoint, p.localEndpointErr
}
func (p *scriptedProxy) GetDatacenter(_ context.Context, host string) (string, error) {
	p.count("GetDatacenter")
	return p.datacenters[host], p.datacenterErr
}
func (p *scriptedProxy) GetTokenToEndpointMap(context.Context) map[string]string {
	p.count("GetTokenToEndpointMap")
	return p.tokenToEndpoint
}
func (p *scriptedProxy) GetPendingCompactions(context.Context) (int, error) {
	p.count("GetPendingCompactions")
	return p.pending, p.pendingErr
}
func (p *scriptedProxy) GetCompactions(context.Context) []map[string]string {
	p.count("GetCompactions")
	return p.compactions
}
