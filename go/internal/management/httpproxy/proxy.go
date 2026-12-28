package httpproxy

// Proxy is HttpCassandraManagementProxy. This file holds the topology and schema reads; repair.go
// holds repair triggering, the job poller and notifications. The metrics proxy is metrics.go
// (MetricsProxy), reached through management.MetricsSource.
//
// Deviations from Java, each where Java lets an unchecked exception escape:
//   - A malformed token (new BigInteger throws NumberFormatException) makes GetTokens log at
//     Error and return an empty slice.
//   - A missing HOST_ID or a duplicate ENDPOINT_IP (Collectors.toMap throws) makes
//     GetEndpointToHostID log at Error and return an empty map.
//   - A table without compaction options (getCompaction().get NPE) gets strategy "UNKNOWN".
//   - A response the generated client cannot decode is handled like Java's ApiException.
//
// Java's Map<List<String>, List<String>> (GetRangeToEndpointMap) and Set<Table>
// (GetTablesForKeyspace) become an ordered slice: see management.RangeToEndpoints and
// management.CassandraManagementProxy.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/mgmtapi"
)

// httpCassandraManagementProxyLogger is the Java logger name of the code ported from HttpCassandraManagementProxy.
const httpCassandraManagementProxyLogger = "io.cassandrareaper.management.http.HttpCassandraManagementProxy"

// Proxy talks to one node's Management API.
type Proxy struct {
	host    string
	client  *mgmtapi.APIClient
	metrics management.MetricsSource
	// metricsCfg is how MetricsProxy reaches this node's metrics endpoint; zero for a proxy built
	// with New alone (http.DefaultClient).
	metricsCfg MetricsConfig

	// mu guards the three maps below, Java's ConcurrentMaps: each access is its own locked
	// section, as each Java map call is atomic on its own.
	mu                    sync.Mutex
	repairStatusHandlers  map[int]management.RepairStatusHandler
	jobTracker            map[string]*jobStatusTracker
	repairStatusExecutors map[int]*serialExecutor
}

var _ management.CassandraManagementProxy = (*Proxy)(nil)

// New returns a proxy for the node at host (Java's endpoint.getHostString()) reached through
// client. metrics serves GetPendingCompactions (NewMetricsProxy for the same host). New starts nothing: the caller starts the job
// poller with StartJobPoller.
func New(host string, client *mgmtapi.APIClient, metrics management.MetricsSource) *Proxy {
	return &Proxy{
		host:                  host,
		client:                client,
		metrics:               metrics,
		repairStatusHandlers:  map[int]management.RepairStatusHandler{},
		jobTracker:            map[string]*jobStatusTracker{},
		repairStatusExecutors: map[int]*serialExecutor{},
	}
}

func (p *Proxy) api() mgmtapi.DefaultAPI { return p.client.DefaultAPI }

var _ management.MetricsProxyProvider = (*Proxy)(nil)

// MetricsProxy returns a metrics proxy for this proxy's host, attributing metrics to node.
//
// Java: MetricsProxy.create(proxy, node) (HttpMetricsProxy.create)
func (p *Proxy) MetricsProxy(node core.Node) management.MetricsProxy {
	return NewMetricsProxy(p.GetHost(), node, p.metricsCfg)
}

// endpointStates returns the node's endpoint states. They are nil, with no error, when the server
// sends an empty body (Java's client returns null): getLocalEndpoint, getClusterName and
// getNodesStatus check for that as Java does; the other methods, where Java would throw a
// NullPointerException, see no entries.
func (p *Proxy) endpointStates(ctx context.Context) (*mgmtapi.EndpointStates, error) {
	states, _, err := p.api().GetEndpointStates(ctx).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	return states, err
}

// entity is states.Entity, nil-safe.
func entity(states *mgmtapi.EndpointStates) []map[string]string {
	if states == nil {
		return nil
	}
	return states.Entity
}

// Java: HttpCassandraManagementProxy.getHost
func (p *Proxy) GetHost() string {
	return p.host
}

// Java: HttpCassandraManagementProxy.getTokens
func (p *Proxy) GetTokens(ctx context.Context) []*big.Int {
	endpointStates, err := p.endpointStates(ctx)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to retrieve endpoint states", "error", err)
		return []*big.Int{}
	}
	tokenList := []*big.Int{}
	for _, states := range entity(endpointStates) {
		// Stargate nodes are part of the endpoint states but do not have tokens
		if isCoordinatorNode(states) {
			continue
		}
		for _, token := range javaSplitComma(states["TOKENS"]) {
			n, ok := new(big.Int).SetString(token, 10)
			if !ok {
				// Java's NumberFormatException escapes; see the file header.
				logging.For(httpCassandraManagementProxyLogger).Error("Failed to parse token from endpoint states", "token", token)
				return []*big.Int{}
			}
			tokenList = append(tokenList, n)
		}
	}
	// sort the list
	slices.SortFunc(tokenList, (*big.Int).Cmp)
	return tokenList
}

// Java: HttpCassandraManagementProxy.getRangeToEndpointMap
func (p *Proxy) GetRangeToEndpointMap(ctx context.Context, keyspace string) (management.RangeToEndpoints, error) {
	resp, _, err := p.api().GetRangeToEndpointMapV2(ctx).KeyspaceName(keyspace).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to retrieve token range to endpoint mapping", "error", err)
		return nil, fmt.Errorf("Failed to retrieve token range to endpoint mapping: %w", err) //lint:ignore ST1005 Java's log message
	}
	if resp == nil {
		return management.RangeToEndpoints{}, nil
	}
	m := make(management.RangeToEndpoints, 0, len(resp.TokenRangeToEndpoints))
	index := map[string]int{} // HashMap.put replaces an equal key's value
	for _, entry := range resp.TokenRangeToEndpoints {
		rng := make([]string, 0, len(entry.Tokens))
		for _, token := range entry.Tokens {
			rng = append(rng, strconv.FormatInt(token, 10))
		}
		key := strings.Join(rng, ",")
		if i, ok := index[key]; ok {
			m[i].Endpoints = entry.Endpoints
			continue
		}
		index[key] = len(m)
		m = append(m, management.RangeEndpoints{Range: rng, Endpoints: entry.Endpoints})
	}
	return m, nil
}

// Java: HttpCassandraManagementProxy.getLocalEndpoint
func (p *Proxy) GetLocalEndpoint(ctx context.Context) (string, error) {
	endpoints, err := p.endpointStates(ctx)
	if err != nil {
		return "", fmt.Errorf("Error getting local endpoint: %w", err) //lint:ignore ST1005 Java's exception message
	}
	if endpoints == nil {
		return "", errors.New("No endpoint state data retrieved") //lint:ignore ST1005 Java's exception message
	}
	for _, state := range entity(endpoints) {
		if state["IS_LOCAL"] == "true" {
			endpoint, ok := state["ENDPOINT_IP"]
			if !ok {
				return "", errors.New("Missing ENDPOINT_IP field in local endpoint state") //lint:ignore ST1005 Java's exception message
			}
			return endpoint, nil
		}
	}
	return "", errors.New("Could not find local endpoint state (IS_LOCAL=true)") //lint:ignore ST1005 Java's exception message
}

// Java: HttpCassandraManagementProxy.getEndpointToHostId
func (p *Proxy) GetEndpointToHostID(ctx context.Context) map[string]string {
	endpoints, err := p.endpointStates(ctx)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to retrieve endpoint states - does the HTTP proxy have connectivity?", "error", err)
		return map[string]string{}
	}
	m := make(map[string]string, len(entity(endpoints)))
	for _, i := range entity(endpoints) {
		ip := i["ENDPOINT_IP"]
		hostID, ok := i["HOST_ID"]
		if !ok {
			// Java's Collectors.toMap throws NullPointerException; see the file header.
			logging.For(httpCassandraManagementProxyLogger).Error("Endpoint state has no HOST_ID", "endpoint", ip)
			return map[string]string{}
		}
		if _, dup := m[ip]; dup {
			// Java's Collectors.toMap throws IllegalStateException; see the file header.
			logging.For(httpCassandraManagementProxyLogger).Error(fmt.Sprintf("Duplicate key %s in endpoint states", ip))
			return map[string]string{}
		}
		m[ip] = hostID
	}
	return m
}

// Java: HttpCassandraManagementProxy.getPartitioner
func (p *Proxy) GetPartitioner(ctx context.Context) (string, error) {
	endpointStates, err := p.endpointStates(ctx)
	if err == nil && len(entity(endpointStates)) == 0 {
		// Java's get(0) throws IndexOutOfBoundsException inside the try.
		err = errors.New("no endpoint states")
	}
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to retrieve partitioner", "error", err)
		return "", fmt.Errorf("Failed to retrieve partitioner: %w", err) //lint:ignore ST1005 Java's log message
	}
	return entity(endpointStates)[0]["PARTITIONER"], nil
}

// Java: HttpCassandraManagementProxy.getClusterName
func (p *Proxy) GetClusterName(ctx context.Context) string {
	// Cluster name is part of Endpoint States.
	endpoints, err := p.endpointStates(ctx)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to retrieve Cluster Name from Endpoint states data", "error", err)
		return ""
	}
	if endpoints == nil {
		logging.For(httpCassandraManagementProxyLogger).Error("No endpoint state data retrieved.")
		return ""
	}
	states := entity(endpoints)
	if len(states) == 0 {
		logging.For(httpCassandraManagementProxyLogger).Error("Endpoint state data was null or empty:\n" + toJSON(endpoints))
		return ""
	}
	// cluster name should be the same for all states
	clusterName, ok := states[0]["CLUSTER_NAME"]
	if !ok {
		logging.For(httpCassandraManagementProxyLogger).Error("Endpoint state data did not contain a CLuster Name:\n" + toJSON(endpoints))
	}
	return clusterName
}

func toJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

// Java: HttpCassandraManagementProxy.getKeyspaces
func (p *Proxy) GetKeyspaces(ctx context.Context) []string {
	keyspaces, _, err := p.api().ListKeyspaces(ctx).KeyspaceName("").Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to list keyspaces", "error", err)
		return []string{}
	}
	if keyspaces == nil {
		return []string{}
	}
	return keyspaces
}

// GetTablesForKeyspace returns the tables sorted by name, duplicates removed as Java's Set would.
//
// Java: HttpCassandraManagementProxy.getTablesForKeyspace
func (p *Proxy) GetTablesForKeyspace(ctx context.Context, keyspace string) ([]core.Table, error) {
	tables, _, err := p.api().ListTablesV1(ctx).KeyspaceName(keyspace).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	if err != nil {
		return nil, fmt.Errorf("Error querying table data: %w", err) //lint:ignore ST1005 Java's exception message
	}
	out := make([]core.Table, 0, len(tables))
	for _, t := range tables {
		var strategy string
		if t.Compaction != nil {
			strategy = (*t.Compaction)["class"]
		}
		out = append(out, core.NewTable(t.Name, strategy))
	}
	slices.SortFunc(out, func(a, b core.Table) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.CompactionStrategy, b.CompactionStrategy))
	})
	return slices.Compact(out), nil
}

// Java: HttpCassandraManagementProxy.getPendingCompactions
func (p *Proxy) GetPendingCompactions(ctx context.Context) (int, error) {
	if p.metrics == nil {
		return 0, errors.New("Failed to retrieve pending compactions") //lint:ignore ST1005 Java's exception message
	}
	tpStatsMetrics, err := p.metrics.CollectTpPendingTasks(ctx)
	if err != nil {
		return 0, fmt.Errorf("Failed to retrieve pending compactions: %w", err) //lint:ignore ST1005 Java's exception message
	}
	for _, metric := range tpStatsMetrics {
		if metric.MetricName == "PendingTasks" && metric.MetricScope == "CompactionExecutor" {
			return int(metric.Value), nil
		}
	}
	return 0, errors.New("Failed to retrieve pending compactions") //lint:ignore ST1005 Java's exception message
}

// IsRepairRunning always reports true, as Java does ("used only in tests now").
//
// Java: HttpCassandraManagementProxy.isRepairRunning
func (p *Proxy) IsRepairRunning(context.Context) (bool, error) {
	return true, nil
}

// Java: HttpCassandraManagementProxy.cancelAllRepairs
func (p *Proxy) CancelAllRepairs(ctx context.Context) {
	if _, _, err := p.api().DeleteRepairsV2(ctx).Execute(); err != nil { //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to cancel all repairs", "error", err)
	}
}

// Java: HttpCassandraManagementProxy.clearSnapshot
func (p *Proxy) ClearSnapshot(ctx context.Context, snapshotName string, keyspaces ...string) error {
	if _, _, err := p.api().ClearSnapshots(ctx).SnapshotNames([]string{snapshotName}).Keyspaces(keyspaces).Execute(); err != nil { //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to clear snapshots", "error", err)
		return fmt.Errorf("clear snapshots: %w", err)
	}
	return nil
}

// ListTablesByKeyspace fails as a whole if any call fails: no partial map.
//
// Java: HttpCassandraManagementProxy.listTablesByKeyspace
func (p *Proxy) ListTablesByKeyspace(ctx context.Context) (map[string][]string, error) {
	tablesByKeyspace := map[string][]string{}
	keyspaces, _, err := p.api().ListKeyspaces(ctx).KeyspaceName("").Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	if err == nil {
		for _, keyspace := range keyspaces {
			var tables []string
			tables, _, err = p.api().ListTables(ctx).KeyspaceName(keyspace).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
			if err != nil {
				break
			}
			tablesByKeyspace[keyspace] = tables
		}
	}
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Warn("Failed to list keyspaces", "error", err)
		return nil, fmt.Errorf("Failed to list keyspaces: %w", err) //lint:ignore ST1005 Java's log message
	}
	return tablesByKeyspace, nil
}

// Java: HttpCassandraManagementProxy.getCassandraVersion
func (p *Proxy) GetCassandraVersion(ctx context.Context) string {
	version, _, err := p.api().GetReleaseVersion(ctx).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to get Cassandra version", "error", err)
		// should not get here
		return "UNKNOWN"
	}
	return version
}

// Java: HttpCassandraManagementProxy.getLiveNodes
func (p *Proxy) GetLiveNodes(ctx context.Context) ([]string, error) {
	endpoints, err := p.endpointStates(ctx)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to fetch live nodes", "error", err)
		return nil, fmt.Errorf("Failed to fetch live nodes: %w", err) //lint:ignore ST1005 Java's log message
	}
	liveNodes := []string{}
	for _, states := range entity(endpoints) {
		if isAlive, ok := states["IS_ALIVE"]; !isCoordinatorNode(states) && ok && strings.EqualFold(isAlive, "true") {
			liveNodes = append(liveNodes, states["ENDPOINT_IP"])
		}
	}
	return liveNodes, nil
}

// Java: HttpCassandraManagementProxy.getTokenToEndpointMap
func (p *Proxy) GetTokenToEndpointMap(ctx context.Context) map[string]string {
	epStates, err := p.endpointStates(ctx)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to get endpoint states", "error", err)
		return nil
	}
	tokenMap := map[string]string{}
	for _, states := range entity(epStates) {
		ip := states["ENDPOINT_IP"]
		// Stargate nodes are part of the endpoint states but do not have tokens
		if !isCoordinatorNode(states) {
			for _, token := range javaSplitComma(states["TOKENS"]) {
				tokenMap[token] = ip
			}
		}
	}
	return tokenMap
}

// compactionFields are Compaction.SERIALIZED_NAME_* in Compactions.asMap's order.
var compactionFields = []struct {
	name  string
	value func(c *mgmtapi.Compaction) any
}{
	{"columnfamily", func(c *mgmtapi.Compaction) any { return c.Columnfamily }},
	{"compactionId", func(c *mgmtapi.Compaction) any { return c.CompactionId }},
	{"completed", func(c *mgmtapi.Compaction) any { return c.Completed }},
	{"description", func(c *mgmtapi.Compaction) any { return c.Description }},
	{"id", func(c *mgmtapi.Compaction) any { return c.Id }},
	{"keyspace", func(c *mgmtapi.Compaction) any { return c.Keyspace }},
	{"operationId", func(c *mgmtapi.Compaction) any { return c.OperationId }},
	{"operationType", func(c *mgmtapi.Compaction) any { return c.OperationType }},
	{"sstables", func(c *mgmtapi.Compaction) any { return c.Sstables }},
	{"targetDirectory", func(c *mgmtapi.Compaction) any { return c.TargetDirectory }},
	{"taskType", func(c *mgmtapi.Compaction) any { return c.TaskType }},
	{"total", func(c *mgmtapi.Compaction) any { return c.Total }},
	{"unit", func(c *mgmtapi.Compaction) any { return c.Unit }},
}

// Java: Compactions.asMap
func compactionAsMap(c *mgmtapi.Compaction) map[string]string {
	m := map[string]string{}
	for _, f := range compactionFields {
		switch v := f.value(c).(type) {
		case *string:
			if v != nil {
				m[f.name] = *v
			}
		case *int64:
			if v != nil {
				m[f.name] = strconv.FormatInt(*v, 10)
			}
		}
	}
	return m
}

// Java: HttpCassandraManagementProxy.getCompactions
func (p *Proxy) GetCompactions(ctx context.Context) []map[string]string {
	compactions, _, err := p.api().GetCompactions(ctx).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to get compactions", "error", err)
		return []map[string]string{}
	}
	out := make([]map[string]string, 0, len(compactions))
	for i := range compactions {
		out = append(out, compactionAsMap(&compactions[i]))
	}
	return out
}

// Java: HttpCassandraManagementProxy.getNodesStatus
func (p *Proxy) GetNodesStatus(ctx context.Context) (view.NodesStatus, error) {
	endpoints, err := p.endpointStates(ctx)
	if err != nil {
		return view.NodesStatus{}, fmt.Errorf("Failed to retrieve endpoint state data: %w", err) //lint:ignore ST1005 Java's exception message
	}
	if endpoints == nil {
		return view.NodesStatus{}, errors.New("No endpoint state data retrieved.") //lint:ignore ST1005 Java's exception message
	}
	return view.NewNodesStatusFromEndpointStates(p.GetHost(), entity(endpoints)), nil
}

// GetDatacenter returns the DC of host, resolved to an address first; "" when no endpoint state
// matches (Java null).
//
// Java: HttpCassandraManagementProxy.getDatacenter
func (p *Proxy) GetDatacenter(ctx context.Context, host string) (string, error) {
	// resolve the host to an IP address
	hostIP, err := resolveHostAddress(ctx, host)
	if err != nil {
		return "", err
	}
	epStates, err := p.endpointStates(ctx)
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Error("Failed to get Datacenter from endpoint states", "error", err)
		return "", fmt.Errorf("Failed to get Datacenter from endpoint states: %w", err) //lint:ignore ST1005 Java's log message
	}
	for _, stateMap := range entity(epStates) {
		if ip, ok := stateMap["ENDPOINT_IP"]; ok && ip == hostIP {
			// we found the ENDPOINT_IP that matches the resolved hostIP, return its DC
			return stateMap["DC"], nil
		}
	}
	// Endpoint states did not have a mapping for ENDPOINT_IP that matches the resolved host IP
	logging.For(httpCassandraManagementProxyLogger).Error("No endpoint states found for host: " + host + ", resolved IP: " + hostIP)
	return "", nil
}

// Java: HttpCassandraManagementProxy.getUntranslatedHost
func (p *Proxy) GetUntranslatedHost(ctx context.Context) (string, error) {
	return p.GetLocalEndpoint(ctx)
}

// Coordinator nodes such as Stargate instances do not have tokens.
//
// Java: HttpCassandraManagementProxy.isCoordinatorNode
func isCoordinatorNode(endpointState map[string]string) bool {
	tokens, ok := endpointState["TOKENS"]
	return !ok || tokens == "null"
}

// javaSplitComma is String.split(","): trailing empty strings are dropped, except that an empty
// input gives one empty string.
func javaSplitComma(s string) []string {
	parts := strings.Split(s, ",")
	if s == "" {
		return parts
	}
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	return parts
}

// resolveHostAddress is InetAddress.getByName(host).getHostAddress(): an IP literal (IPv6 possibly
// in brackets) is used as is, an empty host is the loopback address, anything else is resolved and
// the first IPv4 address wins over the first IPv6 one. A failure is Java's UnknownHostException.
func resolveHostAddress(ctx context.Context, host string) (string, error) {
	if host == "" {
		return "127.0.0.1", nil
	}
	literal := host
	if strings.HasPrefix(literal, "[") && strings.HasSuffix(literal, "]") {
		literal = literal[1 : len(literal)-1]
	}
	if ip := net.ParseIP(literal); ip != nil {
		return javaHostAddress(ip), nil
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return "", fmt.Errorf("%s: %w", host, err)
	}
	if len(addrs) == 0 {
		return "", fmt.Errorf("%s: no addresses", host)
	}
	for _, a := range addrs {
		if a.IP.To4() != nil {
			return javaHostAddress(a.IP), nil
		}
	}
	return javaHostAddress(addrs[0].IP), nil
}

// javaHostAddress formats ip like InetAddress.getHostAddress: dotted IPv4 (IPv4-mapped IPv6
// addresses become IPv4, as Java parses them), else eight lower-case hex groups without leading
// zeros and without "::" compression.
func javaHostAddress(ip net.IP) string {
	if v4 := ip.To4(); v4 != nil {
		return v4.String()
	}
	ip16 := ip.To16()
	groups := make([]string, 8)
	for i := range groups {
		groups[i] = strconv.FormatUint(uint64(ip16[2*i])<<8|uint64(ip16[2*i+1]), 16)
	}
	return strings.Join(groups, ":")
}
