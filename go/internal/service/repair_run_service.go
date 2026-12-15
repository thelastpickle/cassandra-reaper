package service

// Java member                                   | Go member                                  | Notes
// COMMA_SEPARATED_LIST_SPLITTER                 | splitCommaList                             | Split on ',', trim any of ` ()[]"'` from both ends, drop empties; order kept.
// DEFAULT_SEGMENT_COUNT_PER_NODE                | DefaultSegmentCountPerNode                 |
// LOG                                           | slog.Default()                             | Messages render the same text as Java's SLF4J output; the exception goes in an "error" attribute.
// context, repairUnitService, clusterFacade,    | appCtx, repairUnitService, clusterFacade,  | clusterFacade is read from appCtx once, as Java's supplier.get() in the constructor.
//   repairRunDao                                |   repairRunDao                             |
// create(context, repairRunDao)                 | NewRepairRunService                        |
// create(context, supplier, dao) (@VisibleForTesting) | (none)                               | Tests set AppContext.ClusterFacade before NewRepairRunService.
// sortByRunState                                | SortByRunState                             | slices.SortStableFunc (Collections.sort is stable); ties by RepairRun.ID.Compare (UUID.compareTo).
// computeGlobalSegmentCount                     | computeGlobalSegmentCount                  | checkArgument → *IllegalArgumentError{""}.
// filterSegmentsByNodes                         | filterSegmentsByNodes                      |
// buildEndpointToRangeMap                       | buildEndpointToRangeMap                    | Go map: its order is never read. Adds an error return for unparsable tokens (Java's NumberFormatException).
// buildReplicasToRangeMap                       | buildReplicasToRangeMap                    | ConcurrentHashMap → []ReplicaRanges in Java's iteration order (javahash).
// createRepairSegments                          | createRepairSegments                       |
// createRepairSegmentsForIncrementalRepair      | createRepairSegmentsForIncrementalRepair   | Map<String, RingRange> → []NodeRange in Java's order. Deviation: a node missing from getEndpointToHostId or an unparsable host ID is a *core.ReaperError (Java: NPE / IllegalArgumentException).
// getDatacentersToRepairBasedOnParam            | GetDatacentersToRepairBasedOnParam         | Optional<String> → string ("" = absent). Set → sorted, de-duplicated []string.
// registerRepairRun                             | RegisterRepairRun                          | cause nil → "no cause specified". The DAO returns an error instead of null.
// generateSegments                              | generateSegments                           | Java's two catch clauses are mapped by error type; see the method.
// getDCsByNodeForRepairSegment                  | getDCsByNodeForRepairSegment               | EndpointSnitchInfoProxy.create(proxy).getDataCenter(node) → SnitchInfo().GetDataCenter(ctx, proxy, node); its error is Java's RuntimeException.
// getClusterNodes                               | getClusterNodes                            | ConcurrentHashMap<String, RingRange> → []NodeRange in Java's order.
// getTableNamesBasedOnParam                     | GetTableNamesBasedOnParam                  | Names checked in Java's HashSet order; returns a sorted, de-duplicated []string.
// getNodesToRepairBasedOnParam                  | GetNodesToRepairBasedOnParam               | Same.
// (HttpCassandraManagementProxy.getRangeToEndpointMap's HashMap) | javaProxyOrder            | Applied once per facade call, so every Java iteration of rangeToEndpoint is reproduced.
//
// Iteration order: Java iterates HashMap / ConcurrentHashMap / HashSet in several places where
// the result depends on it (coalesced segments, the incremental per-node ranges, which unknown
// name an error reports). Go reproduces those orders with internal/javahash. If a bin would be
// treeified (9 keys colliding in one bin), the order is not emulated: Go logs a warning and keeps
// the input order (deviation, practically unreachable).

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/javahash"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// DefaultSegmentCountPerNode is used when a run asks for 0 segments per node.
const DefaultSegmentCountPerNode = 64

// RepairRunService registers repair runs and computes their segments.
//
// Java: RepairRunService
type RepairRunService struct {
	appCtx            *AppContext
	repairUnitService *RepairUnitService
	clusterFacade     ClusterFacade
	repairRunDao      storage.RepairRunDAO
}

// NodeRange is one entry of Java's Map<String, RingRange> of nodes: a node and the first range
// it was seen replicating (as first endpoint).
type NodeRange struct {
	Node  string
	Range core.RingRange
}

// NewRepairRunService returns a service on appCtx, its ClusterFacade and repairRunDao.
//
// Java: RepairRunService.create(AppContext, IRepairRunDao)
func NewRepairRunService(appCtx *AppContext, repairRunDao storage.RepairRunDAO) *RepairRunService {
	return &RepairRunService{
		appCtx:            appCtx,
		repairUnitService: NewRepairUnitService(appCtx),
		clusterFacade:     appCtx.ClusterFacade,
		repairRunDao:      repairRunDao,
	}
}

// SortByRunState puts non-terminated runs first, then orders by run ID.
//
// Java: RepairRunService.sortByRunState
func SortByRunState(runs []core.RepairRun) {
	slices.SortStableFunc(runs, func(o1, o2 core.RepairRun) int {
		if !o1.RunState.IsTerminated() && o2.RunState.IsTerminated() {
			return -1 // o1 appears first.
		} else if o1.RunState.IsTerminated() && !o2.RunState.IsTerminated() {
			return 1 // o2 appears first.
		}
		// Both RunStates have equal isFinished() values; compare on time instead.
		return o1.ID.Compare(o2.ID)
	})
}

// Java: RepairRunService.computeGlobalSegmentCount
func computeGlobalSegmentCount(segmentCountPerNode int, endpointToRange map[string][]core.RingRange) (int, error) {
	if len(endpointToRange) < 1 {
		return 0, &IllegalArgumentError{}
	}
	perNode := segmentCountPerNode
	if perNode == 0 {
		perNode = DefaultSegmentCountPerNode
	}
	return len(endpointToRange) * perNode, nil
}

// Java: RepairRunService.filterSegmentsByNodes
func filterSegmentsByNodes(segments []core.Segment, unit core.RepairUnit, endpointToRange map[string][]core.RingRange) []core.Segment {
	if len(unit.Nodes) == 0 {
		return segments
	}
	var filtered []core.Segment
	for _, segment := range segments {
		if segmentOnNodes(segment, unit, endpointToRange) {
			filtered = append(filtered, segment)
		}
	}
	return filtered
}

// segmentOnNodes is filterSegmentsByNodes' filter lambda. Any match counts, so the map's
// iteration order does not matter.
func segmentOnNodes(segment core.Segment, unit core.RepairUnit, endpointToRange map[string][]core.RingRange) bool {
	firstRange := segment.BaseRange
	for endpoint, ranges := range endpointToRange {
		if slices.Contains(unit.Nodes, endpoint) {
			for _, r := range ranges {
				if r.Encloses(firstRange) {
					return true
				}
			}
		}
	}
	return false
}

// parseRange is Java's `new RingRange(entry.getKey().toArray(...))`: an unparsable token is a
// NumberFormatException, i.e. an IllegalArgumentException.
func parseRange(r []string) (core.RingRange, error) {
	if len(r) < 2 {
		// Java: ArrayIndexOutOfBoundsException, not caught by generateSegments.
		return core.RingRange{}, fmt.Errorf("malformed token range %v", r)
	}
	rng, err := core.ParseRingRange(r[0], r[1])
	if err != nil {
		return core.RingRange{}, &IllegalArgumentError{Message: err.Error()}
	}
	return rng, nil
}

// Java: RepairRunService.buildEndpointToRangeMap
func buildEndpointToRangeMap(rangeToEndpoint management.RangeToEndpoints) (map[string][]core.RingRange, error) {
	endpointToRange := map[string][]core.RingRange{}
	for _, entry := range rangeToEndpoint {
		rng, err := parseRange(entry.Range)
		if err != nil {
			return nil, err
		}
		for _, endpoint := range entry.Endpoints {
			endpointToRange[endpoint] = append(endpointToRange[endpoint], rng)
		}
	}
	return endpointToRange, nil
}

// buildReplicasToRangeMap groups the ranges by sorted replica set. Groups come in the iteration
// order of Java's ConcurrentHashMap keyed by the sorted replica list; ranges within a group in
// the order rangeToEndpoint is given (callers pass javaProxyOrder's output).
//
// Java: RepairRunService.buildReplicasToRangeMap
func buildReplicasToRangeMap(rangeToEndpoint management.RangeToEndpoints) ([]ReplicaRanges, error) {
	var groups []ReplicaRanges
	index := map[string]int{}
	for _, entry := range rangeToEndpoint {
		rng, err := parseRange(entry.Range)
		if err != nil {
			return nil, err
		}
		sortedReplicas := slices.Sorted(slices.Values(entry.Endpoints))
		key := strings.Join(sortedReplicas, "\x00")
		i, ok := index[key]
		if !ok {
			i = len(groups)
			index[key] = i
			groups = append(groups, ReplicaRanges{Replicas: sortedReplicas})
		}
		groups[i].Ranges = append(groups[i].Ranges, rng)
	}
	hashes := make([]int32, len(groups))
	for i, g := range groups {
		hashes[i] = javahash.ListHash(g.Replicas)
	}
	order, err := javahash.ConcurrentHashMapOrder(hashes)
	return applyJavaOrder(groups, order, err), nil
}

// applyJavaOrder permutes items by a javahash order. On ErrTreeified it keeps the input order.
func applyJavaOrder[T any](items []T, order []int, err error) []T {
	if err != nil {
		slog.Default().Warn(fmt.Sprintf("Java hash order not reproduced: %v; using response order", err))
		return items
	}
	out := make([]T, len(items))
	for i, idx := range order {
		out[i] = items[idx]
	}
	return out
}

// javaProxyOrder returns the entries in the iteration order of the HashMap that Java's
// HttpCassandraManagementProxy.getRangeToEndpointMap builds: new HashMap<>(list.size()) keyed by
// the range's token list, filled in response order (a repeated range keeps its first position
// and its last endpoints).
func javaProxyOrder(m management.RangeToEndpoints) management.RangeToEndpoints {
	var entries management.RangeToEndpoints
	index := map[string]int{}
	for _, e := range m {
		key := strings.Join(e.Range, "\x00")
		if i, ok := index[key]; ok {
			entries[i].Endpoints = e.Endpoints
			continue
		}
		index[key] = len(entries)
		entries = append(entries, e)
	}
	hashes := make([]int32, len(entries))
	for i, e := range entries {
		hashes[i] = javahash.ListHash(e.Range)
	}
	order, err := javahash.HashMapOrderWithCapacity(hashes, len(m))
	return applyJavaOrder(entries, order, err)
}

// javaHashSetOrder returns the distinct names in the iteration order of a Java HashSet filled
// with names in order (Guava Sets.newHashSet(Iterable)).
func javaHashSetOrder(names []string) []string {
	var distinct []string
	for _, n := range names {
		if !slices.Contains(distinct, n) {
			distinct = append(distinct, n)
		}
	}
	hashes := make([]int32, len(distinct))
	for i, n := range distinct {
		hashes[i] = javahash.StringHash(n)
	}
	order, err := javahash.HashMapOrder(hashes)
	return applyJavaOrder(distinct, order, err)
}

// splitCommaList is COMMA_SEPARATED_LIST_SPLITTER:
// Splitter.on(',').trimResults(CharMatcher.anyOf(" ()[]\"'")).omitEmptyStrings().
func splitCommaList(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.Trim(part, " ()[]\"'"); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// GetDatacentersToRepairBasedOnParam parses the datacenters parameter ("" = absent).
//
// Java: RepairRunService.getDatacentersToRepairBasedOnParam
func GetDatacentersToRepairBasedOnParam(datacenters string) []string {
	datacentersToRepair := []string{}
	if datacenters != "" {
		datacentersToRepair = sortedSet(splitCommaList(datacenters))
	}
	return datacentersToRepair
}

// GetTableNamesBasedOnParam parses the tables parameter ("" = absent) and checks that keyspace
// has every table named.
//
// Java: RepairRunService.getTableNamesBasedOnParam
func (s *RepairRunService) GetTableNamesBasedOnParam(ctx context.Context, cluster core.Cluster, keyspace, tableNamesParam string) ([]string, error) {
	tables, err := s.clusterFacade.GetTablesForKeyspace(ctx, cluster, keyspace)
	if err != nil {
		return nil, err
	}
	knownTables := make([]string, 0, len(tables))
	for _, t := range tables {
		knownTables = append(knownTables, t.Name)
	}
	if len(knownTables) == 0 {
		slog.Default().Debug(fmt.Sprintf("no known tables for keyspace %s in cluster %s", keyspace, cluster.Name))
		return nil, &IllegalArgumentError{Message: "no column families found for keyspace"}
	}

	tableNames := []string{}
	if tableNamesParam != "" {
		tableNames = javaHashSetOrder(splitCommaList(tableNamesParam))
		for _, name := range tableNames {
			if !slices.Contains(knownTables, name) {
				return nil, &IllegalArgumentError{Message: "keyspace doesn't contain a table named \"" + name + "\""}
			}
		}
	}
	return sortedSet(tableNames), nil
}

// GetNodesToRepairBasedOnParam parses the nodes parameter ("" = absent) and checks that the
// cluster has every node named.
//
// Java: RepairRunService.getNodesToRepairBasedOnParam
func (s *RepairRunService) GetNodesToRepairBasedOnParam(ctx context.Context, cluster core.Cluster, nodesToRepairParam string) ([]string, error) {
	endpointToHostID, err := s.clusterFacade.GetEndpointToHostID(ctx, cluster)
	if err != nil {
		return nil, err
	}
	if len(endpointToHostID) == 0 {
		slog.Default().Debug(fmt.Sprintf("no nodes found in cluster %s", cluster.Name))
		return nil, &IllegalArgumentError{Message: "no nodes found in cluster"}
	}

	nodesToRepair := []string{}
	if nodesToRepairParam != "" {
		nodesToRepair = javaHashSetOrder(splitCommaList(nodesToRepairParam))
		for _, node := range nodesToRepair {
			if _, ok := endpointToHostID[node]; !ok {
				return nil, &IllegalArgumentError{Message: "cluster \"" + cluster.Name + "\" doesn't contain a node named \"" + node + "\""}
			}
		}
	}
	return sortedSet(nodesToRepair), nil
}
