package management

// ClusterFacade ports management/ClusterFacade.java. Every public Java method:
//
// Java method                                         | Go                                   | Status
// create(context)                                     | NewClusterFacade                     | ported: one facade built at wiring and shared; the caches are instance fields, not static.
// clearCaches()                                       | ClearCaches                          | ported; also empties the datacenter cache (Java never clears it).
// maybeCleanupEndpointFromScylla(map) (protected)     | maybeCleanupEndpointFromScylla       | ported: keeps input order and appends the merged [first, last] entry last.
// parseCompactionStats(json)                          | parseCompactionStats                 | ported: the current format, else the old one (a list of compactions).
// connectToManagementMechanism(cluster, endpoints)    | ConnectToManagementMechanism         | ported; an error in SIDECAR (Java: IllegalArgumentException).
// getClusterName(cluster, endpoints)                  | GetClusterName                       | ported.
// getClusterName(node)                                | GetClusterNameForNode                | ported.
// getPartitioner(cluster, endpoints)                  | GetPartitioner                       | ported.
// getLiveNodes(cluster)                               | GetLiveNodes                         | ported.
// getLiveNodes(cluster, endpoints)                    | GetLiveNodesEndpoints                | ported.
// getNodesStatus(cluster)                             | GetNodesStatus                       | ported.
// getCassandraVersion(cluster)                        | GetCassandraVersion                  | ported.
// getCassandraVersion(cluster, endpoints)             | GetCassandraVersionEndpoints         | ported.
// getTokens(cluster)                                  | GetTokens                            | ported.
// getRangeToEndpointMap(cluster, keyspace)            | GetRangeToEndpointMap                | ported; response order (RangeToEndpoints). Java's AssertionError branch is a JMX artefact: a loader error is returned as is.
// getTablesForKeyspace(cluster, keyspace)             | GetTablesForKeyspace                 | ported; RGO-15's slice sorted by name.
// listTablesByKeyspace(cluster)                       | ListTablesByKeyspace                 | ported.
// getKeyspaces(cluster)                               | GetKeyspaces                         | ported.
// getEndpointToHostId(cluster)                        | GetEndpointToHostID                  | ported.
// tokenRangeToEndpoint(cluster, keyspace, segment)    | TokenRangeToEndpoint                 | ported; ring entries in response order.
// getRangesForLocalEndpoint(cluster, keyspace)        | GetRangesForLocalEndpoint            | ported.
// getDatacenter(cluster, endpoint)                    | GetDatacenter                        | ported.
// getDatacenter(node)                                 | GetDatacenterForNode                 | ported.
// getLocalEndpoint(node)                              | GetLocalEndpoint                     | ported.
// getTokensByNode(cluster)                            | GetTokensByNode                      | ported; each node's tokens sorted numerically (Java: HashMap order).
// listActiveCompactions(node)                         | ListActiveCompactions(ctx, cluster, node) | ported; takes the cluster (core.Node has none). A node that is not accessible is an error on storage that is not shared (Java: ClassCastException).
// listCompactionStatsDirect(node)                     | ListCompactionStatsDirect            | ported (with CompactionProxy.listActiveCompactions and getPendingCompactions).
// nodeIsDirectlyAccessible(nodeDc, node)              | NodeIsDirectlyAccessible             | ported; the local node is ClusterFacadeConfig.LocalNode.
// collectGenericMetrics(node)                         | (none)                               | dropped (generic metric storage is distributed-only; the HTTP proxy returns an empty list).
// collectPercentRepairedMetrics(node, keyspace)       | CollectPercentRepairedMetrics        | ported (Heart).
// getClientRequestLatencies(node)                     | (none)                               | dropped (latency endpoint dropped).
// getDroppedMessages(node)                            | (none)                               | dropped (dropped-messages endpoint dropped).
// convertToDroppedMessages(metrics)                   | (none)                               | dropped (only getDroppedMessages uses it).
// getTpStats(node)                                    | (none)                               | dropped (tpstats endpoint dropped).
// convertToThreadPoolStats(metrics)                   | (none)                               | dropped (only getTpStats uses it).
// convertToMetricsHistogram(metrics)                  | (none)                               | dropped (only getClientRequestLatencies uses it).
// takeSnapshot(name, host, keyspaces)                 | (none)                               | dropped (snapshots are a dropped feature).
// listSnapshots(host)                                 | (none)                               | dropped (snapshots).
// clearSnapshot(name, host)                           | (none)                               | dropped (snapshots).
// connect(cluster)                                    | Connect                              | ported.
// connect(cluster, endpoints)                         | ConnectEndpoints                     | ported.
// connect(node)                                       | ConnectNode                          | ported.
// connect(node, endpoints)                            | ConnectNodeEndpoints                 | ported.
//
// Deviations: the three TTLs are 60 s constants (Java reads io.cassandrareaper.management.*_ttl_seconds
// JVM system properties); a canceled context does not mark the cluster unreachable.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// clusterFacadeLogger is the Java logger name of the code ported from ClusterFacade.
const clusterFacadeLogger = "io.cassandrareaper.management.ClusterFacade"

// compactionProxyLogger is the Java logger name of the code ported from CompactionProxy.
const compactionProxyLogger = "io.cassandrareaper.management.CompactionProxy"

const (
	clusterVersionsTTL       = 60 * time.Second // Java: cluster_versions_ttl_seconds default
	tablesInKeyspaceTTL      = 60 * time.Second // Java: tables_in_keyspace_ttl_seconds default
	tokenRangesInKeyspaceTTL = 60 * time.Second // Java: token_ranges_in_keyspace_ttl_seconds default

	defaultClusterTimeoutInDays = 7 // Java: ReaperApplicationConfiguration.getClusterTimeoutInDays
)

// Localhost is the local node in SIDECAR unless enforcedLocalNode names it.
//
// Java: ClusterFacade.LOCALHOST
const Localhost = "127.0.0.1"

// ClusterFacadeConfig is the part of the configuration the facade reads.
type ClusterFacadeConfig struct {
	DatacenterAvailability config.DatacenterAvailability
	// ClusterTimeoutInDays is how long an ACTIVE cluster may go uncontacted before a failed
	// connection marks it UNREACHABLE. 0 means Java's default, 7.
	ClusterTimeoutInDays int
	// EnforcedLocalNode is the node every connection goes to in SIDECAR; "" means 127.0.0.1.
	EnforcedLocalNode string
	// LocalNode is the address of the local node in SIDECAR, the only one directly accessible there.
	LocalNode string
	// Operations has what the other instances stored about the nodes they reach; nil when the
	// storage is not shared.
	Operations storage.OperationsDAO
}

// clusterKey is Java's Pair<Cluster, String>; Cluster.equals compares names.
type clusterKey struct {
	cluster string
	value   string
}

// ClusterFacade gives the engine and the HTTP API cluster topology, schema, replicas,
// compactions and metrics, through the Management API with Java's caching.
//
// Java: ClusterFacade
type ClusterFacade struct {
	cfg      ClusterFacadeConfig
	factory  ConnectionFactory
	clusters storage.ClusterDAO
	clock    Clock

	clusterVersions       *ttlCache[clusterKey, string]
	tablesInKeyspace      *ttlCache[clusterKey, []core.Table]
	tokenRangesInKeyspace *ttlCache[clusterKey, RangeToEndpoints]
	snitch                *EndpointSnitchInfo

	// async runs cluster state updates; Java's Async single-thread executor.
	async func(fn func())
}

// NewClusterFacade returns a facade with empty caches. A nil clock is the wall clock.
//
// Java: ClusterFacade.create
func NewClusterFacade(cfg ClusterFacadeConfig, factory ConnectionFactory, clusters storage.ClusterDAO, clock Clock) *ClusterFacade {
	if clock == nil {
		clock = wallClock{}
	}
	if cfg.ClusterTimeoutInDays == 0 {
		cfg.ClusterTimeoutInDays = defaultClusterTimeoutInDays
	}
	return &ClusterFacade{
		cfg:                   cfg,
		factory:               factory,
		clusters:              clusters,
		clock:                 clock,
		clusterVersions:       newTTLCache[clusterKey, string](clusterVersionsTTL, clock),
		tablesInKeyspace:      newTTLCache[clusterKey, []core.Table](tablesInKeyspaceTTL, clock),
		tokenRangesInKeyspace: newTTLCache[clusterKey, RangeToEndpoints](tokenRangesInKeyspaceTTL, clock),
		snitch:                NewEndpointSnitchInfo(),
		async:                 (&serialWorker{}).submit,
	}
}

// ClearCaches empties every cache.
//
// Java: ClusterFacade.clearCaches
func (f *ClusterFacade) ClearCaches() {
	f.clusterVersions.invalidateAll()
	f.tablesInKeyspace.invalidateAll()
	f.tokenRangesInKeyspace.invalidateAll()
	f.snitch.clear()
}

// SetAsync replaces the runner of cluster state updates (markClusterActive and
// markClusterUnreachable), by default a background serial worker. It is for tests, which pass
// func(fn func()) { fn() } to assert on cluster state without waiting; nil restores a new
// worker. Call it before the facade is used. Not in Java.
func (f *ClusterFacade) SetAsync(run func(fn func())) {
	if run == nil {
		run = (&serialWorker{}).submit
	}
	f.async = run
}

// SnitchInfo returns the facade's datacenter cache, Java's static EndpointSnitchInfoProxy cache.
func (f *ClusterFacade) SnitchInfo() *EndpointSnitchInfo {
	return f.snitch
}

// maybeCleanupEndpointFromScylla makes a Scylla range map look like Cassandra's: the two edge
// entries ("", last] and (first, "") merge into (first, last], appended last.
//
// Java: ClusterFacade.maybeCleanupEndpointFromScylla
func maybeCleanupEndpointFromScylla(endpointMap RangeToEndpoints) RangeToEndpoints {
	result := RangeToEndpoints{}
	firstToken, lastToken := "", ""
	var lastNode []string
	for _, entry := range endpointMap {
		nodeStartToken, nodeEndToken := entry.Range[0], entry.Range[1]
		switch {
		case nodeStartToken == "":
			lastToken = nodeEndToken
			lastNode = entry.Endpoints
		case nodeEndToken == "":
			firstToken = nodeStartToken
		default:
			result = append(result, entry)
		}
	}
	if firstToken != "" && lastToken != "" {
		result = append(result, RangeEndpoints{Range: []string{firstToken, lastToken}, Endpoints: lastNode})
	}
	return result
}

// ConnectToManagementMechanism connects to any of endpoints.
//
// Java: ClusterFacade.connectToManagementMechanism
func (f *ClusterFacade) ConnectToManagementMechanism(ctx context.Context, cluster core.Cluster, endpoints []string) (CassandraManagementProxy, error) {
	if f.isInSidecarMode() {
		return nil, errors.New("connectToManagementMechanism is not allowed in sidecar mode")
	}
	return f.connectImpl(ctx, cluster, endpoints)
}

// GetClusterName returns the cluster name reported by any of endpoints.
//
// Java: ClusterFacade.getClusterName(Cluster, Collection)
func (f *ClusterFacade) GetClusterName(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error) {
	proxy, err := f.ConnectEndpoints(ctx, cluster, endpoints)
	if err != nil {
		return "", err
	}
	return proxy.GetClusterName(ctx), nil
}

// GetClusterNameForNode returns the name of the cluster node belongs to.
//
// Java: ClusterFacade.getClusterName(Node)
func (f *ClusterFacade) GetClusterNameForNode(ctx context.Context, node core.Node) (string, error) {
	proxy, err := f.ConnectNode(ctx, node)
	if err != nil {
		return "", err
	}
	return proxy.GetClusterName(ctx), nil
}

// GetPartitioner returns the partitioner reported by any of endpoints.
//
// Java: ClusterFacade.getPartitioner
func (f *ClusterFacade) GetPartitioner(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error) {
	proxy, err := f.ConnectEndpoints(ctx, cluster, endpoints)
	if err != nil {
		return "", err
	}
	return proxy.GetPartitioner(ctx)
}

// GetLiveNodes returns the live nodes, asking the seed hosts.
//
// Java: ClusterFacade.getLiveNodes(Cluster)
func (f *ClusterFacade) GetLiveNodes(ctx context.Context, cluster core.Cluster) ([]string, error) {
	return f.GetLiveNodesEndpoints(ctx, cluster, cluster.SeedHosts)
}

// GetLiveNodesEndpoints returns the live nodes, asking any of endpoints.
//
// Java: ClusterFacade.getLiveNodes(Cluster, Collection)
func (f *ClusterFacade) GetLiveNodesEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) ([]string, error) {
	proxy, err := f.ConnectEndpoints(ctx, cluster, endpoints)
	if err != nil {
		return nil, err
	}
	return proxy.GetLiveNodes(ctx)
}

// GetNodesStatus returns the gossip state of every node.
//
// Java: ClusterFacade.getNodesStatus
func (f *ClusterFacade) GetNodesStatus(ctx context.Context, cluster core.Cluster) (view.NodesStatus, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return view.NodesStatus{}, err
	}
	return proxy.GetNodesStatus(ctx)
}

// GetCassandraVersion returns the Cassandra version, asking the seed hosts.
//
// Java: ClusterFacade.getCassandraVersion(Cluster)
func (f *ClusterFacade) GetCassandraVersion(ctx context.Context, cluster core.Cluster) (string, error) {
	return f.GetCassandraVersionEndpoints(ctx, cluster, cluster.SeedHosts)
}

// GetCassandraVersionEndpoints returns the cached version of the first endpoint that has one, or
// connects to any of endpoints and caches the answer under the connected host.
//
// Java: ClusterFacade.getCassandraVersion(Cluster, Collection)
func (f *ClusterFacade) GetCassandraVersionEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) (string, error) {
	for _, endpoint := range endpoints {
		if version, ok := f.clusterVersions.getIfPresent(clusterKey{cluster.Name, endpoint}); ok {
			return version, nil
		}
	}
	proxy, err := f.ConnectEndpoints(ctx, cluster, endpoints)
	if err != nil {
		return "", err
	}
	version := proxy.GetCassandraVersion(ctx)
	f.clusterVersions.put(clusterKey{cluster.Name, proxy.GetHost()}, version)
	return version, nil
}

// GetTokens returns the tokens of the cluster.
//
// Java: ClusterFacade.getTokens
func (f *ClusterFacade) GetTokens(ctx context.Context, cluster core.Cluster) ([]*big.Int, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return proxy.GetTokens(ctx), nil
}

// GetRangeToEndpointMap returns the replicas of each token range of keyspace, cached for 60 s.
// Callers must not modify the result.
//
// Java: ClusterFacade.getRangeToEndpointMap
func (f *ClusterFacade) GetRangeToEndpointMap(ctx context.Context, cluster core.Cluster, keyspace string) (RangeToEndpoints, error) {
	return f.tokenRangesInKeyspace.get(clusterKey{cluster.Name, keyspace}, func() (RangeToEndpoints, error) {
		return f.getRangeToEndpointMapImpl(ctx, cluster, keyspace)
	})
}

// GetTablesForKeyspace returns the tables of keyspaceName sorted by name, cached for 60 s.
// Callers must not modify the result.
//
// Java: ClusterFacade.getTablesForKeyspace
func (f *ClusterFacade) GetTablesForKeyspace(ctx context.Context, cluster core.Cluster, keyspaceName string) ([]core.Table, error) {
	return f.tablesInKeyspace.get(clusterKey{cluster.Name, keyspaceName}, func() ([]core.Table, error) {
		return f.getTablesForKeyspaceImpl(ctx, cluster, keyspaceName)
	})
}

// ListTablesByKeyspace returns the table names of each keyspace.
//
// Java: ClusterFacade.listTablesByKeyspace
func (f *ClusterFacade) ListTablesByKeyspace(ctx context.Context, cluster core.Cluster) (map[string][]string, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return proxy.ListTablesByKeyspace(ctx)
}

// GetKeyspaces returns the keyspace names.
//
// Java: ClusterFacade.getKeyspaces
func (f *ClusterFacade) GetKeyspaces(ctx context.Context, cluster core.Cluster) ([]string, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return proxy.GetKeyspaces(ctx), nil
}

// GetEndpointToHostID returns the host id of each endpoint.
//
// Java: ClusterFacade.getEndpointToHostId
func (f *ClusterFacade) GetEndpointToHostID(ctx context.Context, cluster core.Cluster) (map[string]string, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return proxy.GetEndpointToHostID(ctx), nil
}

// TokenRangeToEndpoint returns the replicas of segment: the replicas of the ring entry enclosing
// its first range, provided every range is enclosed by an entry with the same replica set
// (compared as sets). Otherwise, or when the ring can't be read, it returns an empty list. Ring
// entries are searched in response order; they don't overlap, so the order can't change the
// result.
//
// Java: ClusterFacade.tokenRangeToEndpoint
func (f *ClusterFacade) TokenRangeToEndpoint(ctx context.Context, cluster core.Cluster, keyspace string, segment core.Segment) []string {
	log := logging.For(clusterFacadeLogger)
	entries, err := f.GetRangeToEndpointMap(ctx, cluster, keyspace)
	if err != nil {
		log.Error("[tokenRangeToEndpoint] no replicas found for token range", "segment", segment, "error", err)
		return []string{}
	}
	ring := make([]core.RingRange, len(entries))
	for i, entry := range entries {
		if len(entry.Range) != 2 {
			log.Error("[tokenRangeToEndpoint] malformed ring entry", "range", entry.Range, "segment", segment)
			return []string{}
		}
		r, err := core.ParseRingRange(entry.Range[0], entry.Range[1])
		if err != nil {
			// Java throws NumberFormatException out of the method.
			log.Error("[tokenRangeToEndpoint] malformed ring entry", "range", entry.Range, "segment", segment, "error", err)
			return []string{}
		}
		ring[i] = r
	}

	// For every sub-range of the segment, find the single ring entry that encloses it and
	// collect its replica set. If any range is not enclosed by any entry, or if the replica
	// sets differ across ranges, the segment straddles ring boundaries introduced by a topology
	// change and must be treated as faulty.
	var replicasForFirstRange []string
	found := false
	for _, segmentRange := range segment.TokenRanges {
		var replicasForRange []string
		enclosed := false
		for i, entryRange := range ring {
			if entryRange.Encloses(segmentRange) {
				replicasForRange = entries[i].Endpoints
				enclosed = true
				break
			}
		}
		if !enclosed {
			log.Warn("[tokenRangeToEndpoint] no enclosing ring entry for sub-range of segment; topology may have changed",
				"subRange", segmentRange, "segment", segment)
			log.Debug("[tokenRangeToEndpoint] checked token ranges", "entries", entries)
			return []string{}
		}
		if !found {
			replicasForFirstRange, found = replicasForRange, true
		} else if !sameSet(replicasForFirstRange, replicasForRange) {
			log.Warn("[tokenRangeToEndpoint] replica sets differ between sub-ranges of segment; topology may have changed",
				"segment", segment, "firstRangeReplicas", replicasForFirstRange,
				"offendingRange", segmentRange, "replicas", replicasForRange)
			return []string{}
		}
	}
	if !found {
		log.Error("[tokenRangeToEndpoint] no replicas found for token range", "segment", segment)
		log.Debug("[tokenRangeToEndpoint] checked token ranges", "entries", entries)
		return []string{}
	}
	return replicasForFirstRange
}

// sameSet is Java's new HashSet<>(a).equals(new HashSet<>(b)).
func sameSet(a, b []string) bool {
	set := func(s []string) map[string]struct{} {
		m := make(map[string]struct{}, len(s))
		for _, v := range s {
			m[v] = struct{}{}
		}
		return m
	}
	sa, sb := set(a), set(b)
	if len(sa) != len(sb) {
		return false
	}
	for v := range sa {
		if _, ok := sb[v]; !ok {
			return false
		}
	}
	return true
}

// GetRangesForLocalEndpoint returns the token ranges of keyspace that the local node replicates. In
// SIDECAR only.
//
// Java: ClusterFacade.getRangesForLocalEndpoint
func (f *ClusterFacade) GetRangesForLocalEndpoint(ctx context.Context, cluster core.Cluster, keyspace string) ([]core.RingRange, error) {
	if !f.isInSidecarMode() {
		return nil, errors.New("This method is only allowed in sidecar mode") //lint:ignore ST1005 Java's exception message
	}
	entries, err := f.GetRangeToEndpointMap(ctx, cluster, keyspace)
	if err != nil {
		return nil, err
	}
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	localEndpoint, err := proxy.GetLocalEndpoint(ctx)
	if err != nil {
		return nil, err
	}
	var localRanges []core.RingRange
	for _, entry := range entries {
		if !slices.Contains(entry.Endpoints, localEndpoint) {
			continue
		}
		if len(entry.Range) != 2 {
			return nil, fmt.Errorf("malformed ring entry %v", entry.Range)
		}
		r, err := core.ParseRingRange(entry.Range[0], entry.Range[1])
		if err != nil {
			return nil, err
		}
		localRanges = append(localRanges, r)
	}
	return localRanges, nil
}

// GetDatacenter returns the datacenter of endpoint.
//
// Java: ClusterFacade.getDatacenter(Cluster, String)
func (f *ClusterFacade) GetDatacenter(ctx context.Context, cluster core.Cluster, endpoint string) (string, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return "", err
	}
	return f.snitch.GetDataCenter(ctx, proxy, endpoint)
}

// GetDatacenterForNode returns the datacenter of node.
//
// Java: ClusterFacade.getDatacenter(Node)
func (f *ClusterFacade) GetDatacenterForNode(ctx context.Context, node core.Node) (string, error) {
	proxy, err := f.ConnectNode(ctx, node)
	if err != nil {
		return "", err
	}
	return f.snitch.GetDataCenterOfProxy(ctx, proxy)
}

// GetLocalEndpoint returns the address node identifies itself with.
//
// Java: ClusterFacade.getLocalEndpoint
func (f *ClusterFacade) GetLocalEndpoint(ctx context.Context, node core.Node) (string, error) {
	proxy, err := f.ConnectNode(ctx, node)
	if err != nil {
		return "", err
	}
	return proxy.GetLocalEndpoint(ctx)
}

// GetTokensByNode returns the tokens of each node, each list sorted numerically ascending (Java:
// HashMap order).
//
// Java: ClusterFacade.getTokensByNode
func (f *ClusterFacade) GetTokensByNode(ctx context.Context, cluster core.Cluster) (map[string][]string, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return getTokensByNode(ctx, proxy)
}

// ListActiveCompactions returns node's pending and running compactions: from the node when it is
// directly accessible, else as another instance stored them. cluster is node's cluster (Java reads node.getCluster()).
//
// Java: ClusterFacade.listActiveCompactions
func (f *ClusterFacade) ListActiveCompactions(ctx context.Context, cluster core.Cluster, node core.Node) (core.CompactionStats, error) {
	log := logging.For(clusterFacadeLogger)
	log.Debug("Listing active compactions for node", "node", node)
	nodeDc, err := f.GetDatacenter(ctx, cluster, node.Hostname)
	if err != nil {
		return core.CompactionStats{}, err
	}
	if f.NodeIsDirectlyAccessible(nodeDc, node.Hostname) {
		log.Debug("Yay!! Node is accessible for management proxy", "node", node.Hostname, "dc", nodeDc)
		// We have direct access to the node
		return f.ListCompactionStatsDirect(ctx, node)
	}
	log.Debug("Node is not accessible through jmx/http", "node", node.Hostname, "dc", nodeDc)
	if f.cfg.Operations != nil {
		// We don't have access to the node, so we'll get data from the database
		text, err := f.cfg.Operations.ListOperations(ctx, node.ClusterName, storage.OpCompaction, node.Hostname)
		if err != nil {
			return core.CompactionStats{}, err
		}
		return parseCompactionStats(text)
	}
	return core.CompactionStats{}, fmt.Errorf("node %s in DC %s is not accessible through the management API", node.Hostname, nodeDc)
}

// parseCompactionStats reads the JSON that an instance stored for a node; "" is no figures.
//
// Java: ClusterFacade.parseCompactionStats
func parseCompactionStats(text string) (core.CompactionStats, error) {
	stats := core.CompactionStats{ActiveCompactions: []core.Compaction{}}
	if text == "" {
		return stats, nil
	}
	if err := unmarshalStrictly(text, &stats); err == nil {
		return stats, nil
	}
	// it can be that the storage had old format of compaction info, so we try to parse that
	stats = core.CompactionStats{}
	if err := unmarshalStrictly(text, &stats.ActiveCompactions); err != nil {
		logging.For(clusterFacadeLogger).Error("Error parsing json", "error", err)
		return core.CompactionStats{}, fmt.Errorf("parse the stored compactions: %w", err)
	}
	return stats, nil
}

// unmarshalStrictly is Jackson's readValue: an unknown field is an error.
func unmarshalStrictly(text string, v any) error {
	d := json.NewDecoder(strings.NewReader(text))
	d.DisallowUnknownFields()
	return d.Decode(v)
}

// ListCompactionStatsDirect connects to node and returns its pending (-1 when unreadable) and
// running compactions.
//
// Java: ClusterFacade.listCompactionStatsDirect
func (f *ClusterFacade) ListCompactionStatsDirect(ctx context.Context, node core.Node) (core.CompactionStats, error) {
	proxy, err := f.ConnectNode(ctx, node)
	if err != nil {
		return core.CompactionStats{}, err
	}
	pending := getPendingCompactions(ctx, proxy)
	active, err := listActiveCompactions(ctx, proxy)
	if err != nil {
		return core.CompactionStats{}, err
	}
	return core.CompactionStats{PendingCompactions: &pending, ActiveCompactions: active}, nil
}

// Java: CompactionProxy.listActiveCompactions
func listActiveCompactions(ctx context.Context, proxy CassandraManagementProxy) ([]core.Compaction, error) {
	activeCompactions := []core.Compaction{}
	for _, c := range proxy.GetCompactions(ctx) {
		progress, err := strconv.ParseInt(c["completed"], 10, 64) // Long.parseLong
		if err != nil {
			return nil, fmt.Errorf("compaction %s: completed: %w", c["compactionId"], err)
		}
		total, err := strconv.ParseInt(c["total"], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("compaction %s: total: %w", c["compactionId"], err)
		}
		activeCompactions = append(activeCompactions, core.Compaction{
			ID:       c["compactionId"],
			Keyspace: c["keyspace"],
			Table:    c["columnfamily"],
			Progress: progress,
			Total:    total,
			Unit:     c["unit"],
			Type:     c["taskType"],
		})
	}
	return activeCompactions, nil
}

// Java: CompactionProxy.getPendingCompactions
func getPendingCompactions(ctx context.Context, proxy CassandraManagementProxy) int {
	pending, err := proxy.GetPendingCompactions(ctx)
	if err != nil {
		logging.For(compactionProxyLogger).Warn("Could not fetch pending compactions from", "host", proxy.GetHost(), "error", err)
		return -1
	}
	return pending
}

// NodeIsDirectlyAccessible reports whether Reaper may reach node through the Management API:
// always under ALL, under LOCAL and EACH only when nodeDc is an accessible datacenter,
// under SIDECAR only when it is the local node.
//
// Java: ClusterFacade.nodeIsDirectlyAccessible
func (f *ClusterFacade) NodeIsDirectlyAccessible(nodeDc, node string) bool {
	avail := f.cfg.DatacenterAvailability
	return avail == config.DatacenterAvailabilityAll ||
		((avail == config.DatacenterAvailabilityEach || avail == config.DatacenterAvailabilityLocal) &&
			slices.Contains(f.factory.GetAccessibleDatacenters(), nodeDc)) ||
		(f.isInSidecarMode() && node == f.cfg.LocalNode)
}

// CollectPercentRepairedMetrics returns the percent repaired of each table of keyspaceName on
// node.
//
// Java: ClusterFacade.collectPercentRepairedMetrics
func (f *ClusterFacade) CollectPercentRepairedMetrics(ctx context.Context, node core.Node, keyspaceName string) ([]GenericMetric, error) {
	proxy, err := f.ConnectNode(ctx, node)
	if err != nil {
		return nil, err
	}
	provider, ok := proxy.(MetricsProxyProvider) // Java: MetricsProxy.create's instanceof
	if !ok {
		return nil, errors.New("Unknown ICassandraManagementProxy implementation") //lint:ignore ST1005 Java's exception message
	}
	metrics, err := provider.MetricsProxy(node).CollectPercentRepairedMetrics(ctx, keyspaceName)
	if err != nil {
		logging.For(clusterFacadeLogger).Error("Failed collecting metrics for host", "host", node, "error", err)
		return nil, fmt.Errorf("collecting percent repaired metrics for %s: %w", node, err)
	}
	return metrics, nil
}

// Java: ClusterFacade.getTablesForKeyspaceImpl
func (f *ClusterFacade) getTablesForKeyspaceImpl(ctx context.Context, cluster core.Cluster, keyspaceName string) ([]core.Table, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return proxy.GetTablesForKeyspace(ctx, keyspaceName)
}

// Java: ClusterFacade.getRangeToEndpointMapImpl
func (f *ClusterFacade) getRangeToEndpointMapImpl(ctx context.Context, cluster core.Cluster, keyspace string) (RangeToEndpoints, error) {
	proxy, err := f.Connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	endpointMap, err := proxy.GetRangeToEndpointMap(ctx, keyspace)
	if err != nil {
		return nil, err
	}
	return maybeCleanupEndpointFromScylla(endpointMap), nil
}

// Connect connects to any of the cluster's seed hosts.
//
// Java: ClusterFacade.connect(Cluster)
func (f *ClusterFacade) Connect(ctx context.Context, cluster core.Cluster) (CassandraManagementProxy, error) {
	return f.connectImpl(ctx, cluster, f.enforceLocalNodeForSidecar(cluster.SeedHosts))
}

// ConnectEndpoints connects to any of endpoints of cluster.
//
// Java: ClusterFacade.connect(Cluster, Collection)
func (f *ClusterFacade) ConnectEndpoints(ctx context.Context, cluster core.Cluster, endpoints []string) (CassandraManagementProxy, error) {
	return f.connectImpl(ctx, cluster, f.enforceLocalNodeForSidecar(endpoints))
}

// ConnectNode connects to node.
//
// Java: ClusterFacade.connect(Node)
func (f *ClusterFacade) ConnectNode(ctx context.Context, node core.Node) (CassandraManagementProxy, error) {
	return f.connectNodeImpl(ctx, node, f.enforceLocalNodeForSidecar([]string{node.Hostname}))
}

// ConnectNodeEndpoints connects to any of endpoints, as nodes of node's cluster.
//
// Java: ClusterFacade.connect(Node, Collection)
func (f *ClusterFacade) ConnectNodeEndpoints(ctx context.Context, node core.Node, endpoints []string) (CassandraManagementProxy, error) {
	return f.connectNodeImpl(ctx, node, f.enforceLocalNodeForSidecar(endpoints))
}

// enforceLocalNodeForSidecar returns the local node in SIDECAR, whatever endpoints are, else endpoints.
//
// Java: ClusterFacade.enforceLocalNodeForSidecar
func (f *ClusterFacade) enforceLocalNodeForSidecar(endpoints []string) []string {
	if f.isInSidecarMode() {
		return []string{cmp.Or(f.cfg.EnforcedLocalNode, Localhost)}
	}
	return endpoints
}

func (f *ClusterFacade) isInSidecarMode() bool {
	return f.cfg.DatacenterAvailability == config.DatacenterAvailabilitySidecar
}

// connectImpl connects to any of endpoints, then marks the cluster active, or unreachable when
// no endpoint answered. A context that ended marks nothing.
//
// Java: ClusterFacade.connectImpl(Cluster, Collection)
func (f *ClusterFacade) connectImpl(ctx context.Context, cluster core.Cluster, endpoints []string) (CassandraManagementProxy, error) {
	nodes := make([]core.Node, len(endpoints))
	for i, host := range endpoints {
		nodes[i] = core.Node{ClusterName: cluster.Name, Hostname: host}
	}
	proxy, err := f.factory.ConnectAny(ctx, nodes)
	if err != nil {
		if ctx.Err() == nil {
			f.markClusterUnreachable(cluster) //nolint:contextcheck // the update runs later on the async worker and must outlive the caller's request
		}
		return nil, err
	}
	f.markClusterActive(cluster) //nolint:contextcheck // the update runs later on the async worker and must outlive the caller's request
	return proxy, nil
}

// Java: ClusterFacade.connectImpl(Node, Collection)
func (f *ClusterFacade) connectNodeImpl(ctx context.Context, node core.Node, endpoints []string) (CassandraManagementProxy, error) {
	nodes := make([]core.Node, len(endpoints))
	for i, host := range endpoints {
		nodes[i] = core.Node{ClusterName: node.ClusterName, Hostname: host}
	}
	return f.factory.ConnectAny(ctx, nodes)
}

// today is Java's LocalDate.now() (system zone) as core's 00:00 UTC date.
func (f *ClusterFacade) today() time.Time {
	y, m, d := f.clock.Now().In(time.Local).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// markClusterActive records today's contact of a known cluster not yet contacted today. It's ok
// for this to run in parallel: state converges.
//
// Java: ClusterFacade.Async.markClusterActive
func (f *ClusterFacade) markClusterActive(cluster core.Cluster) bool {
	today := f.today()
	if cluster.State != core.ClusterStateUnknown && !today.Equal(cluster.LastContact) {
		updated := cluster
		updated.State = core.ClusterStateActive
		updated.LastContact = today
		f.async(func() { f.updateCluster(updated) })
		return true
	}
	return false
}

// markClusterUnreachable marks an ACTIVE cluster UNREACHABLE once its last contact is older than
// ClusterTimeoutInDays. It's ok for this to run in parallel: state converges.
//
// Java: ClusterFacade.Async.markClusterUnreachable
func (f *ClusterFacade) markClusterUnreachable(cluster core.Cluster) bool {
	if cluster.State == core.ClusterStateActive &&
		f.today().AddDate(0, 0, -f.cfg.ClusterTimeoutInDays).After(cluster.LastContact) {
		updated := cluster
		updated.State = core.ClusterStateUnreachable
		f.async(func() { f.updateCluster(updated) })
		return true
	}
	return false
}

// updateCluster writes c. Java's executor drops the Future, so a failure is only logged.
func (f *ClusterFacade) updateCluster(c core.Cluster) {
	if _, err := f.clusters.UpdateCluster(context.Background(), c); err != nil {
		logging.For(clusterFacadeLogger).Warn("Failed updating cluster state", "cluster", c.Name, "error", err)
	}
}

// serialWorker runs submitted functions one at a time in submission order on at most one
// goroutine, which exits when the queue is empty (Java: Executors.newSingleThreadExecutor).
type serialWorker struct {
	mu      sync.Mutex
	queue   []func()
	running bool
}

func (w *serialWorker) submit(fn func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.queue = append(w.queue, fn)
	if !w.running {
		w.running = true
		go w.run()
	}
}

func (w *serialWorker) run() {
	for {
		w.mu.Lock()
		if len(w.queue) == 0 {
			w.running = false
			w.mu.Unlock()
			return
		}
		fn := w.queue[0]
		w.queue = w.queue[1:]
		w.mu.Unlock()
		fn()
	}
}
