package service

// Java member                                   | Go member                                  | Notes
// COMMA_SEPARATED_LIST_SPLITTER                 | splitCommaList                             | Split on ',', trim any of ` ()[]"'` from both ends, drop empties; order kept.
// DEFAULT_SEGMENT_COUNT_PER_NODE                | DefaultSegmentCountPerNode                 |
// LOG                                           | logging.For(repairRunServiceLogger)        | Messages render the same text as Java's SLF4J output; the exception goes in an "error" attribute.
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
//   (its try block)                             | generateTokenSegments, errClass            | Go-only split: returns which catch clause an error takes.
// getDCsByNodeForRepairSegment                  | getDCsByNodeForRepairSegment               | EndpointSnitchInfoProxy.create(proxy).getDataCenter(node) → SnitchInfo().GetDataCenter(ctx, proxy, node); its error is Java's RuntimeException.
//   (the part of its try that can throw)        | dcByNode                                   | Go-only split.
// getClusterNodes                               | getClusterNodes                            | ConcurrentHashMap<String, RingRange> → []NodeRange in Java's order.
// getTableNamesBasedOnParam                     | GetTableNamesBasedOnParam                  | Names checked in Java's HashSet order; returns a sorted, de-duplicated []string.
// getNodesToRepairBasedOnParam                  | GetNodesToRepairBasedOnParam               | Same.
// (proxy HashMap<>(n) + Scylla cleanup copy)   | javaProxyOrder                             | The order of the map Java's ClusterFacade.getRangeToEndpointMap returns. Applied once per facade call, so every Java iteration of rangeToEndpoint is reproduced.
//
// Iteration order: Java iterates HashMap / ConcurrentHashMap / HashSet in several places where
// the result depends on it (coalesced segments, the incremental per-node ranges, which unknown
// name an error reports). Go reproduces those orders with internal/javahash. If a bin would be
// treeified (9 keys colliding in one bin), the order is not emulated: Go logs a warning and keeps
// the insertion order (deviation, practically unreachable). Helpers: javaProxyOrder,
// javaHashSetOrder, applyJavaOrder.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/javahash"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// repairRunServiceLogger is the Java logger name of the code ported from RepairRunService.
const repairRunServiceLogger = "io.cassandrareaper.service.RepairRunService"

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

// applyJavaOrder permutes items by a javahash order. On ErrTreeified it logs a warning and keeps
// the insertion order.
func applyJavaOrder[T any](items []T, order []int, err error) []T {
	if err != nil {
		logging.For(repairRunServiceLogger).Warn(fmt.Sprintf("Java hash order not reproduced: %v; using insertion order", err))
		return items
	}
	out := make([]T, len(items))
	for i, idx := range order {
		out[i] = items[idx]
	}
	return out
}

// javaProxyOrder returns the entries in the order Java iterates the map that
// ClusterFacade.getRangeToEndpointMap returns. Two hash maps make that order:
// HttpCassandraManagementProxy.getRangeToEndpointMap fills new HashMap<>(list.size()) in response
// order (a repeated range keeps its first position and its last endpoints), and
// ClusterFacade.maybeCleanupEndpointFromScylla copies that map, in its iteration order, into
// Maps.newHashMap(). Both are keyed by the range's token list.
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
	rangeHashes := func(es management.RangeToEndpoints) []int32 {
		hashes := make([]int32, len(es))
		for i, e := range es {
			hashes[i] = javahash.ListHash(e.Range)
		}
		return hashes
	}
	order, err := javahash.HashMapOrderWithCapacity(rangeHashes(entries), len(m))
	entries = applyJavaOrder(entries, order, err)
	order, err = javahash.HashMapOrder(rangeHashes(entries))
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

// SplitCommaList is RepairRunService.COMMA_SEPARATED_LIST_SPLITTER, for the resources
// (RepairRunResource.splitStateParam).
func SplitCommaList(s string) []string { return splitCommaList(s) }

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
		logging.For(repairRunServiceLogger).Debug(fmt.Sprintf("no known tables for keyspace %s in cluster %s", keyspace, cluster.Name))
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
		logging.For(repairRunServiceLogger).Debug(fmt.Sprintf("no nodes found in cluster %s", cluster.Name))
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

// createRepairSegments makes one segment builder per token segment.
//
// Java: RepairRunService.createRepairSegments
func createRepairSegments(tokenSegments []core.Segment, unit core.RepairUnit) []core.RepairSegmentBuilder {
	repairSegmentBuilders := make([]core.RepairSegmentBuilder, 0, len(tokenSegments))
	for _, r := range tokenSegments {
		repairSegmentBuilders = append(repairSegmentBuilders, core.NewRepairSegmentBuilder(r, unit.ID))
	}
	return repairSegmentBuilders
}

// createRepairSegmentsForIncrementalRepair makes one segment builder per node, coordinated by
// that node, in the order of nodes.
//
// Java: RepairRunService.createRepairSegmentsForIncrementalRepair
func createRepairSegmentsForIncrementalRepair(ctx context.Context, nodes []NodeRange, unit core.RepairUnit, cluster core.Cluster, facade ClusterFacade) ([]core.RepairSegmentBuilder, error) {
	endpointHostIDMap, err := facade.GetEndpointToHostID(ctx, cluster)
	if err != nil {
		return nil, err
	}

	repairSegmentBuilders := make([]core.RepairSegmentBuilder, 0, len(nodes))
	for _, rng := range nodes {
		hostID, ok := endpointHostIDMap[rng.Node]
		if !ok {
			// deviation: Java's UUID.fromString(null) throws NullPointerException.
			return nil, core.NewReaperError(fmt.Sprintf("no host ID for node %s", rng.Node))
		}
		id, err := core.ParseUUID(hostID)
		if err != nil {
			// deviation: Java's UUID.fromString throws IllegalArgumentException.
			return nil, core.NewReaperErrorWithCause(fmt.Sprintf("invalid host ID %q for node %s", hostID, rng.Node), err)
		}
		segment, err := core.NewSegmentBuilder().WithTokenRanges([]core.RingRange{rng.Range}).Build()
		if err != nil {
			return nil, err
		}
		repairSegmentBuilders = append(repairSegmentBuilders,
			core.NewRepairSegmentBuilder(segment, unit.ID).
				WithReplicas(map[string]string{}).
				WithCoordinatorHost(rng.Node).
				WithHostID(id))
	}
	return repairSegmentBuilders, nil
}

// RegisterRepairRun creates a repair run with its segments but does not start it. cause nil is
// Java's Optional.empty().
//
// Creating a repair run involves: 1) split token range into segments 2) create a RepairRun
// instance 3) create RepairSegment instances linked to RepairRun.
//
// Java: RepairRunService.registerRepairRun
func (s *RepairRunService) RegisterRepairRun(
	ctx context.Context,
	cluster core.Cluster,
	unit core.RepairUnit,
	cause *string,
	owner string,
	segmentsPerNode int,
	repairParallelism core.RepairParallelism,
	intensity float64,
	adaptiveSchedule bool,
) (core.RepairRun, error) {
	// preparing a repair run involves several steps
	// the first step is to generate token segments
	// Non subrange incremental repair will generate a single segment per node
	// Other types of repairs (full and subrange incremental) will generate segments
	perNode := unit.IncrementalRepair && !unit.SubrangeIncrementalRepair
	var tokenSegments []core.Segment
	if !perNode {
		var err error
		if tokenSegments, err = s.generateSegments(ctx, cluster, segmentsPerNode, unit); err != nil {
			return core.RepairRun{}, err
		}
	}
	// checkNotNull(tokenSegments): generateSegments never returns a nil list without an error.

	nodes, err := s.getClusterNodes(ctx, cluster, unit)
	if err != nil {
		return core.RepairRun{}, err
	}
	// the next step is to prepare a repair run object
	segments := len(tokenSegments)
	if perNode {
		segments = len(nodes)
	}

	causeText := "no cause specified"
	if cause != nil {
		causeText = *cause
	}
	tables, err := s.repairUnitService.GetTablesToRepair(ctx, cluster, unit)
	if err != nil {
		return core.RepairRun{}, err
	}
	runBuilder := core.NewRepairRunBuilder(cluster.Name, unit.ID).
		WithCreationTime(s.appCtx.Clock.Now()).
		WithIntensity(intensity).
		WithSegmentCount(segments).
		WithRepairParallelism(repairParallelism).
		WithCause(causeText).
		WithOwner(owner).
		WithTables(tables).
		WithAdaptiveSchedule(adaptiveSchedule)

	// the last preparation step is to generate actual repair segments
	var segmentBuilders []core.RepairSegmentBuilder
	if perNode {
		if segmentBuilders, err = createRepairSegmentsForIncrementalRepair(ctx, nodes, unit, cluster, s.clusterFacade); err != nil {
			return core.RepairRun{}, err
		}
	} else {
		segmentBuilders = createRepairSegments(tokenSegments, unit)
	}

	// Java's `null == repairRun` branch ("failed storing repair run for cluster ...") cannot
	// happen: the Go DAO reports a failure as an error, returned as is.
	return s.repairRunDao.AddRepairRun(ctx, runBuilder, segmentBuilders)
}

// errClass is which of Java's catch clauses in generateSegments an error from the try block takes.
type errClass int

const (
	catchReaperException errClass = iota // logged, segments stay empty
	catchIllegalArgument                 // rethrown as "Couldn't get endpoints for tokens"
	uncaught                             // propagates unchanged
)

// generateSegments splits the token ring for unit into segments and computes each segment's
// replicas by datacenter.
//
// Java: RepairRunService.generateSegments
func (s *RepairRunService) generateSegments(ctx context.Context, targetCluster core.Cluster, segmentCountPerNode int, unit core.RepairUnit) ([]core.Segment, error) {
	log := logging.For(repairRunServiceLogger)

	if targetCluster.Partitioner == "" {
		return nil, &IllegalStateError{Message: "no partitioner for cluster: " + targetCluster.Name}
	}
	sg, err := NewSegmentGenerator(targetCluster.Partitioner)
	if err != nil {
		return nil, err
	}

	segments, class, err := s.generateTokenSegments(ctx, targetCluster, segmentCountPerNode, unit, sg)
	if err != nil {
		switch class {
		case catchReaperException:
			log.Warn(fmt.Sprintf("couldn't connect to any host: %s, life sucks...", javaList(targetCluster.SeedHosts)), "error", err)
			segments = nil
		case catchIllegalArgument:
			log.Error("Couldn't get endpoints for tokens")
			return nil, core.NewReaperErrorWithCause("Couldn't get endpoints for tokens", err)
		default:
			return nil, err
		}
	}

	if len(segments) == 0 && (!unit.IncrementalRepair || unit.SubrangeIncrementalRepair) {
		errMsg := fmt.Sprintf("failed to generate repair segments for cluster \"%s\"", targetCluster.Name)
		log.Error(errMsg)
		return nil, core.NewReaperError(errMsg)
	}

	// Compute replicas per DC for each segment
	segmentsWithReplicas := make([]core.Segment, 0, len(segments))
	for _, segment := range segments {
		replicas, err := s.getDCsByNodeForRepairSegment(ctx, targetCluster, segment, unit.KeyspaceName, unit)
		if err != nil {
			return nil, err
		}
		withReplicas, err := core.NewSegmentBuilder().
			WithBaseRange(segment.BaseRange).
			WithTokenRanges(segment.TokenRanges).
			WithReplicas(replicas).
			Build()
		if err != nil {
			return nil, err
		}
		segmentsWithReplicas = append(segmentsWithReplicas, withReplicas)
	}
	return segmentsWithReplicas, nil
}

// generateTokenSegments is the try block of Java's generateSegments. It reports which catch
// clause an error takes: facade errors and the generator's *core.ReaperError are
// ReaperExceptions, *IllegalArgumentError (bad tokens, no endpoints) is an
// IllegalArgumentException, anything else (the generator's *IllegalStateError) is uncaught.
func (s *RepairRunService) generateTokenSegments(ctx context.Context, targetCluster core.Cluster, segmentCountPerNode int, unit core.RepairUnit, sg *SegmentGenerator) ([]core.Segment, errClass, error) {
	classify := func(err error) errClass {
		var iae *IllegalArgumentError
		var re *core.ReaperError
		switch {
		case errors.As(err, &iae):
			return catchIllegalArgument
		case errors.As(err, &re):
			return catchReaperException
		default:
			return uncaught
		}
	}

	tokens, err := s.clusterFacade.GetTokens(ctx, targetCluster)
	if err != nil {
		return nil, catchReaperException, err
	}
	facadeMap, err := s.clusterFacade.GetRangeToEndpointMap(ctx, targetCluster, unit.KeyspaceName)
	if err != nil {
		return nil, catchReaperException, err
	}
	rangeToEndpoint := javaProxyOrder(facadeMap)
	endpointToRange, err := buildEndpointToRangeMap(rangeToEndpoint)
	if err != nil {
		return nil, classify(err), err
	}
	replicasToRange, err := buildReplicasToRangeMap(rangeToEndpoint)
	if err != nil {
		return nil, classify(err), err
	}
	cassandraVersion, err := s.clusterFacade.GetCassandraVersion(ctx, targetCluster)
	if err != nil {
		return nil, catchReaperException, err
	}

	globalSegmentCount, err := computeGlobalSegmentCount(segmentCountPerNode, endpointToRange)
	if err != nil {
		return nil, catchIllegalArgument, err
	}

	generated, err := sg.GenerateSegments(
		globalSegmentCount,
		tokens,
		unit.IncrementalRepair && !unit.SubrangeIncrementalRepair,
		replicasToRange,
		cassandraVersion)
	if err != nil {
		return nil, classify(err), err
	}
	return filterSegmentsByNodes(generated, unit, endpointToRange), 0, nil
}

// getDCsByNodeForRepairSegment returns the datacenter of each replica of segment, keeping only
// the unit's datacenters when it names any. Two attempts.
//
// Java: RepairRunService.getDCsByNodeForRepairSegment
func (s *RepairRunService) getDCsByNodeForRepairSegment(ctx context.Context, cluster core.Cluster, segment core.Segment, keyspace string, unit core.RepairUnit) (map[string]string, error) {
	const maxAttempts = 2
	for attempt := 0; attempt < maxAttempts; attempt++ {
		// A connect error is a ReaperException: Java does not catch it here.
		proxy, err := s.clusterFacade.Connect(ctx, cluster)
		if err != nil {
			return nil, err
		}
		// when hosts are coming up or going down, this method can throw an
		// UndeclaredThrowableException
		dcByNode, err := s.dcByNode(ctx, proxy, cluster, keyspace, segment)
		if err == nil {
			if len(unit.Datacenters) == 0 {
				return dcByNode, nil
			}
			filtered := map[string]string{}
			for node, dc := range dcByNode {
				if slices.Contains(unit.Datacenters, dc) {
					filtered[node] = dc
				}
			}
			return filtered, nil
		}
		if attempt < maxAttempts-1 {
			logging.For(repairRunServiceLogger).Warn(fmt.Sprintf("Failed getting replicas for token range %s. Attempt %d of %d",
				segment.BaseRange, attempt+1, maxAttempts), "error", err)
		}
	}

	return nil, core.NewReaperError(fmt.Sprintf("Failed getting replicas for token range (%s, %s)",
		segment.BaseRange.Start, segment.BaseRange.End))
}

// dcByNode is the body of getDCsByNodeForRepairSegment's try block that can throw Java's
// RuntimeException: the snitch lookups.
func (s *RepairRunService) dcByNode(ctx context.Context, proxy management.CassandraManagementProxy, cluster core.Cluster, keyspace string, segment core.Segment) (map[string]string, error) {
	nodes := s.clusterFacade.TokenRangeToEndpoint(ctx, cluster, keyspace, segment)
	dcByNode := make(map[string]string, len(nodes))
	for _, node := range nodes {
		dc, err := s.clusterFacade.SnitchInfo().GetDataCenter(ctx, proxy, node)
		if err != nil {
			return nil, err
		}
		dcByNode[node] = dc
	}
	return dcByNode, nil
}

// getClusterNodes returns, per node, the first range (in Java's iteration order) whose first
// replica is that node, in the iteration order of Java's ConcurrentHashMap of nodes.
//
// Java: RepairRunService.getClusterNodes
func (s *RepairRunService) getClusterNodes(ctx context.Context, targetCluster core.Cluster, unit core.RepairUnit) ([]NodeRange, error) {
	facadeMap, err := s.clusterFacade.GetRangeToEndpointMap(ctx, targetCluster, unit.KeyspaceName)
	if err != nil {
		// Java logs the placeholder unfilled: the exception is its only argument.
		logging.For(repairRunServiceLogger).Error("couldn't connect to any host: {}, will try next one", "error", err)
		return nil, core.WrapReaperError(err)
	}

	var nodesWithRanges []NodeRange
	seen := map[string]bool{}
	for _, tokenRangeToEndpoint := range javaProxyOrder(facadeMap) {
		if len(tokenRangeToEndpoint.Endpoints) == 0 {
			// Java: IndexOutOfBoundsException from getValue().get(0), not caught.
			return nil, fmt.Errorf("no endpoints for token range %v", tokenRangeToEndpoint.Range)
		}
		node := tokenRangeToEndpoint.Endpoints[0]
		rng, err := parseRange(tokenRangeToEndpoint.Range)
		if err != nil {
			return nil, err
		}
		if !seen[node] { // putIfAbsent
			seen[node] = true
			nodesWithRanges = append(nodesWithRanges, NodeRange{Node: node, Range: rng})
		}
	}

	hashes := make([]int32, len(nodesWithRanges))
	for i, n := range nodesWithRanges {
		hashes[i] = javahash.StringHash(n.Node)
	}
	order, err := javahash.ConcurrentHashMapOrder(hashes)
	return applyJavaOrder(nodesWithRanges, order, err), nil
}
