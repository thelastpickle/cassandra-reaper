package api

// Java member                              | Go member                          | Notes
// RepairRunResource                        | repairRunResource                  | One per server, built by registerResources.
// context, repairUnitService, repairRunService, repairRunDao | appCtx, repairUnitService, repairRunService, repairRunDao |
// checkRequestForAddRepair                 | checkRequestForAddRepair           | Package function (RGO-40 calls it too); reads the query itself.
// isStarting, isPausing, isResuming, isRetrying, isAborting | same names        |
// buildRepairRunUri                        | repairRunURI                       |
// splitStateParam                          | splitStateParam                    | null → ok false.
// checkRepairParallelismString             | checkRepairParallelismString       |
// createMissingArgumentResponse            | missingArgument                    |
// parseRunState                            | parseRunState                      |
// parseIntensity                           | parseIntensity                     | NaN refused (deviation, see there).
// getSegments, getIncrementalRepair, getSubrangeIncrementalRepair, getIntensity | same names |

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// repairRunResourceLogger is the Java logger of RepairRunResource, its static helpers included.
const repairRunResourceLogger = "io.cassandrareaper.resources.RepairRunResource"

// defaultRepairThreadCount is the top-level repairThreadCount, which the Docker image's
// cassandra-reaper.yml never sets, so it is always Java's default (getRepairThreadCount).
const defaultRepairThreadCount = 1

// addRepairIntParams are POST /repair_run's Optional<Integer> query parameters.
var addRepairIntParams = []string{"segmentCountPerNode", "repairThreadCount", "timeout"}

// repairRunResource serves /repair_run.
//
// Java: RepairRunResource
type repairRunResource struct {
	appCtx            *service.AppContext
	repairUnitService *service.RepairUnitService
	repairRunService  *service.RepairRunService
	repairRunDao      storage.RepairRunDAO
	logger            *slog.Logger // RepairRunResource
	exceptions        *slog.Logger // LoggingExceptionMapper
}

// newRepairRunResource builds the resource on app's run DAO. root is the server's unnamed
// logger (nil: the default logger); the resource names its records.
//
// Java: RepairRunResource.<init>
func newRepairRunResource(app *service.AppContext, root *slog.Logger) *repairRunResource {
	dao := app.Storage.RepairRunDao()
	return &repairRunResource{
		appCtx:            app,
		repairUnitService: service.NewRepairUnitService(app),
		repairRunService:  service.NewRepairRunService(app, dao),
		repairRunDao:      dao,
		logger:            logging.Named(root, repairRunResourceLogger),
		exceptions:        logging.Named(root, loggingExceptionMapperLogger),
	}
}

// checkRequestForAddRepair validates the query of a request that adds a repair run or schedule,
// in Java's order. status is 0 when the request passes; otherwise the caller answers status
// with msg as text (application/json). err is what Java does not catch (a storage failure).
// The Optional<Integer> parameters must already have been checked with queryIntsParse; one that
// does not convert counts as absent here.
//
// Java: RepairRunResource.checkRequestForAddRepair
func checkRequestForAddRepair(ctx context.Context, appCtx *service.AppContext, q url.Values) (status int, msg string, err error) {
	clusterName, hasClusterName := optString(q, "clusterName")
	if !hasClusterName {
		return missingArgument("clusterName")
	}
	if _, ok := optString(q, "keyspace"); !ok {
		return missingArgument("keyspace")
	}
	if _, ok := optString(q, "owner"); !ok {
		return missingArgument("owner")
	}
	if status, msg := checkRepairSettings(q); status != 0 {
		return status, msg, nil
	}
	if status, msg := checkIncrementalFlags(q); status != 0 {
		return status, msg, nil
	}

	cluster, err := appCtx.Storage.ClusterDao().GetCluster(ctx, core.ToSymbolicName(clusterName))
	if errors.Is(err, storage.ErrNotFound) {
		return 404, `Cluster "` + clusterName + `" not found`, nil
	}
	if err != nil {
		return 0, "", err
	}
	_, hasDatacenters := optString(q, "datacenters")
	if _, hasNodes := optString(q, "nodes"); hasDatacenters && hasNodes {
		return 400, `Parameters "datacenters" and "nodes" are mutually exclusive.`, nil
	}
	if status, msg := checkIncrementalSupported(ctx, appCtx, cluster, clusterName, q); status != 0 {
		return status, msg, nil
	}
	status, msg = checkTablesForceAndTimeout(q)
	return status, msg, nil
}

// checkRepairSettings checks segmentCountPerNode, repairParallelism and intensity. status is 0
// when they pass.
func checkRepairSettings(q url.Values) (status int, msg string) {
	if n, present, _ := optInt(q, "segmentCountPerNode"); present && (n < 0 || n > 1000) {
		return 400, `invalid query parameter "segmentCountPerNode", maximum value is 100000`
	}
	if p, ok := optString(q, "repairParallelism"); ok {
		if msg, ok := checkRepairParallelismString(p); !ok {
			logging.For(repairRunResourceLogger).Error(msg)
			return 400, msg
		}
	}
	if s, ok := optString(q, "intensity"); ok {
		if _, msg := parseIntensity(s); msg != "" {
			return 400, msg
		}
	}
	return 0, ""
}

// checkIncrementalFlags checks that incrementalRepair and subrangeIncrementalRepair are
// booleans. status is 0 when they pass.
func checkIncrementalFlags(q url.Values) (status int, msg string) {
	incrementalRepairStr, hasIncremental := optString(q, "incrementalRepair")
	if hasIncremental && !isJavaBooleanString(incrementalRepairStr) {
		return 400, `invalid query parameter "incrementalRepair", expecting [True,False]`
	}
	subrangeIncrementalStr, hasSubrange := optString(q, "subrangeIncrementalRepair")
	if hasSubrange && !isJavaBooleanString(subrangeIncrementalStr) {
		return 400, `invalid query parameter "subrangeIncrementalStr", expecting [True,False]`
	}
	return 0, ""
}

// checkIncrementalSupported checks that the cluster's Cassandra version supports the incremental
// repair the request asks for. The version is only read when it asks for one; an unknown version
// passes. clusterName is the cluster as the request spells it. status is 0 when the request passes.
func checkIncrementalSupported(ctx context.Context, appCtx *service.AppContext, cluster core.Cluster, clusterName string, q url.Values) (status int, msg string) {
	minVersion, tooOld := incrementalMinVersion(q)
	if minVersion == "" {
		return 0, ""
	}
	version, err := appCtx.ClusterFacade.GetCassandraVersion(ctx, cluster)
	if err != nil {
		msg := fmt.Sprintf("find version of cluster %s failed", cluster.Name)
		logging.For(repairRunResourceLogger).Error(msg, "error", err)
		return 500, msg
	}
	if version == "" { // Java: null
		return 0, ""
	}
	c, err := management.VersionCompare(version, minVersion)
	if err != nil {
		// Java: versionCompare's IllegalArgumentException, caught with the cluster lookup's.
		return 404, `No cluster found with name "` + clusterName + `"`
	}
	if c < 0 {
		return 400, tooOld
	}
	return 0, ""
}

// incrementalMinVersion is the oldest Cassandra version that supports the incremental repair the
// request asks for, and the message for an older one. minVersion is "" when it asks for none.
// Subrange incremental repair wins over incrementalRepair, which is then not looked at.
func incrementalMinVersion(q url.Values) (minVersion, tooOld string) {
	if s, ok := optString(q, "subrangeIncrementalRepair"); ok && strings.EqualFold(s, "true") {
		return "4.0.0", "Subrange incremental repair does not work with Cassandra versions before 4.0.0"
	}
	if s, ok := optString(q, "incrementalRepair"); ok && strings.EqualFold(s, "true") {
		return "2.1.0", "Incremental repair does not work with Cassandra versions before 2.1"
	}
	return "", ""
}

// checkTablesForceAndTimeout checks that tables and blacklistedTables are not both given, then
// force and timeout. status is 0 when they pass.
func checkTablesForceAndTimeout(q url.Values) (status int, msg string) {
	_, hasTables := optString(q, "tables")
	if _, hasBlacklist := optString(q, "blacklistedTables"); hasTables && hasBlacklist {
		return 400, "invalid to specify a table list and a blacklist"
	}
	if force, ok := optString(q, "force"); ok && !isJavaBooleanString(force) {
		return 400, `invalid query parameter "force", expecting [True,False]`
	}
	if timeout, present, _ := optInt(q, "timeout"); present && timeout == 0 {
		return 400, `invalid query parameter "timeout", should be higher than 0`
	}
	return 0, ""
}

// isJavaBooleanString is Java's s.toUpperCase() equal to "TRUE" or "FALSE".
func isJavaBooleanString(s string) bool {
	u := strings.ToUpper(s)
	return u == "TRUE" || u == "FALSE"
}

// isStarting reports NOT_STARTED → RUNNING.
//
// Java: RepairRunResource.isStarting
func isStarting(oldState, newState core.RunState) bool {
	return oldState == core.RunStateNotStarted && newState == core.RunStateRunning
}

// isPausing reports RUNNING → PAUSED.
//
// Java: RepairRunResource.isPausing
func isPausing(oldState, newState core.RunState) bool {
	return oldState == core.RunStateRunning && newState == core.RunStatePaused
}

// isResuming reports PAUSED → RUNNING.
//
// Java: RepairRunResource.isResuming
func isResuming(oldState, newState core.RunState) bool {
	return oldState == core.RunStatePaused && newState == core.RunStateRunning
}

// isRetrying reports ERROR → RUNNING.
//
// Java: RepairRunResource.isRetrying
func isRetrying(oldState, newState core.RunState) bool {
	return oldState == core.RunStateError && newState == core.RunStateRunning
}

// isAborting reports any state but ERROR → ABORTED.
//
// Java: RepairRunResource.isAborting
func isAborting(oldState, newState core.RunState) bool {
	return oldState != core.RunStateError && newState == core.RunStateAborted
}

// splitStateParam splits the state query parameter with Java's COMMA_SEPARATED_LIST_SPLITTER and
// checks each chunk against the RunState names, case-insensitively. The set holds the chunks as
// given (so later matching on RunState.name() is case-sensitive, as in Java). ok is false when a
// chunk is not a state (Java: null). An absent parameter gives an empty set.
//
// Java: RepairRunResource.splitStateParam
func splitStateParam(state string, present bool) (states map[string]struct{}, ok bool) {
	states = map[string]struct{}{}
	if !present {
		return states, true
	}
	chunks := service.SplitCommaList(state)
	for _, chunk := range chunks {
		if _, err := core.ParseRunState(strings.ToUpper(chunk)); err != nil {
			logging.For(repairRunResourceLogger).Warn(fmt.Sprintf("Listing repair runs called with erroneous states: %s", state), "error", err)
			return nil, false
		}
	}
	for _, chunk := range chunks {
		states[chunk] = struct{}{}
	}
	return states, true
}

// repairParallelismValues is Arrays.toString(RepairParallelism.values()): Cassandra's enum
// toString is the lower-case wire name.
const repairParallelismValues = "[sequential, parallel, dc_parallel]"

// checkRepairParallelismString checks RepairParallelism.valueOf(s.toUpperCase()); on failure it
// returns Java's message and false.
//
// Java: RepairRunResource.checkRepairParallelismString
func checkRepairParallelismString(repairParallelism string) (string, bool) {
	if _, err := core.ParseRepairParallelism(strings.ToUpper(repairParallelism)); err != nil {
		return `invalid repair parallelism given "` + repairParallelism + `", must be one of: ` + repairParallelismValues, false
	}
	return "", true
}

// missingArgument is Java's 400 "<name> argument missing".
//
// Java: RepairRunResource.createMissingArgumentResponse
func missingArgument(argumentName string) (int, string, error) {
	return 400, argumentName + " argument missing", nil
}

// parseRunState is RunState.valueOf(input.toUpperCase()); msg is Java's ValidationException
// message when it fails.
//
// Java: RepairRunResource.parseRunState
func parseRunState(input string) (state core.RunState, msg string) {
	state, err := core.ParseRunState(strings.ToUpper(input))
	if err != nil {
		return 0, `invalid "state" argument: ` + input
	}
	return state, ""
}

// parseIntensity parses an intensity with Java's Double.parseDouble and checks it is in (0, 1].
// msg is Java's ValidationException message when it fails.
//
// Deviation (decision 2026-12-16): Java's range check lets NaN through (every comparison with
// NaN is false) and stores a run with a NaN intensity, which Jackson then writes as invalid
// JSON. Go refuses NaN with the range message.
//
// Java: RepairRunResource.parseIntensity
func parseIntensity(input string) (intensity float64, msg string) {
	intensity, ok := javaParseDouble(input)
	if !ok {
		return 0, `invalid value for query parameter "intensity": ` + input
	}
	if math.IsNaN(intensity) || intensity <= 0.0 || intensity > 1.0 {
		return 0, `query parameter "intensity" must be in range (0.0, 1.0]: ` + input
	}
	return intensity, ""
}

var (
	javaDecimalDouble = regexp.MustCompile(`^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?[fFdD]?$`)
	javaHexDouble     = regexp.MustCompile(`^[+-]?0[xX](?:[0-9a-fA-F]+\.?|[0-9a-fA-F]*\.[0-9a-fA-F]+)[pP][+-]?[0-9]+[fFdD]?$`)
)

// javaParseDouble is Java's Double.parseDouble: leading and trailing characters <= ' ' are
// trimmed; "NaN" and "Infinity" with an optional sign; decimal and hexadecimal (with a p
// exponent) literals with an optional f/F/d/D suffix. A value too large is ±Infinity.
func javaParseDouble(s string) (float64, bool) {
	s = strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
	unsigned := strings.TrimLeft(s, "+-")
	if len(s)-len(unsigned) <= 1 {
		switch unsigned {
		case "NaN":
			return math.NaN(), true
		case "Infinity":
			if strings.HasPrefix(s, "-") {
				return math.Inf(-1), true
			}
			return math.Inf(1), true
		}
	}
	if !javaDecimalDouble.MatchString(s) && !javaHexDouble.MatchString(s) {
		return 0, false
	}
	s = strings.TrimRight(s, "fFdD") // at most one suffix: the patterns end in a digit before it
	v, err := strconv.ParseFloat(s, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return v, true
}

// getSegments is the segment count per node of a new run: the configured one, or the query's
// unless the repair is incremental without subrange; -1 for incremental without subrange.
//
// Java: RepairRunResource.getSegments
func (r *repairRunResource) getSegments(segmentCountPerNode int, hasSegmentCountPerNode, subrangeIncrementalRepair, incrementalRepair bool) int {
	segments := r.appCtx.Config.SegmentCountPerNode
	if !incrementalRepair || subrangeIncrementalRepair {
		if hasSegmentCountPerNode {
			r.logger.Debug(fmt.Sprintf("using given segment count %d instead of configured value %d", segmentCountPerNode, r.appCtx.Config.SegmentCountPerNode))
			segments = segmentCountPerNode
		}
	} else {
		// hijack the segment count in case of incremental repair
		segments = -1
	}
	return segments
}

// getIncrementalRepair is Boolean.parseBoolean of the parameter, or the configured default.
//
// Java: RepairRunResource.getIncrementalRepair
func (r *repairRunResource) getIncrementalRepair(incrementalRepairStr string, present bool) bool {
	if present {
		return strings.EqualFold(incrementalRepairStr, "true")
	}
	incrementalRepair := r.appCtx.Config.IncrementalRepair
	r.logger.Debug(fmt.Sprintf("no incremental repair given, so using default value: %t", incrementalRepair))
	return incrementalRepair
}

// getSubrangeIncrementalRepair is Boolean.parseBoolean of the parameter, or the configured
// default.
//
// Java: RepairRunResource.getSubrangeIncrementalRepair
func (r *repairRunResource) getSubrangeIncrementalRepair(subrangeIncrementalRepairStr string, present bool) bool {
	if present {
		return strings.EqualFold(subrangeIncrementalRepairStr, "true")
	}
	subrangeIncrementalRepair := r.appCtx.Config.SubrangeIncrementalRepair
	r.logger.Debug(fmt.Sprintf("no subrange incremental repair given, so using default value: %t", subrangeIncrementalRepair))
	return subrangeIncrementalRepair
}

// getIntensity is Double.parseDouble of the parameter (already checked by parseIntensity), or
// the configured default.
//
// Java: RepairRunResource.getIntensity
func (r *repairRunResource) getIntensity(intensityStr string, present bool) float64 {
	if present {
		intensity, _ := javaParseDouble(intensityStr)
		return intensity
	}
	intensity := r.appCtx.Config.RepairIntensity
	r.logger.Debug(fmt.Sprintf("no intensity given, so using default value: %v", intensity))
	return intensity
}

// registerRepairRunResource registers the routes of RepairRunResource with their @RolesAllowed.
func registerRepairRunResource(s *Server, r *repairRunResource) {
	read := s.Auth().RolesAllowed("user", "operator")
	write := s.Auth().RolesAllowed("operator")
	s.HandleApp("POST /repair_run", write(http.HandlerFunc(r.addRepairRun)))
	s.HandleApp("PUT /repair_run/{id}/state/{state}", write(http.HandlerFunc(r.modifyRunState)))
	s.HandleApp("PUT /repair_run/{id}/intensity/{intensity}", write(http.HandlerFunc(r.modifyRunIntensity)))
	s.HandleApp("GET /repair_run", read(http.HandlerFunc(r.listRepairRuns)))
	s.HandleApp("GET /repair_run/{id}", read(http.HandlerFunc(r.getRepairRun)))
	s.HandleApp("DELETE /repair_run/{id}", write(http.HandlerFunc(r.deleteRepairRun)))
	s.HandleApp("POST /repair_run/purge", write(http.HandlerFunc(r.purgeRepairRuns)))
	s.HandleApp("GET /repair_run/{id}/segments", read(http.HandlerFunc(r.getRepairRunSegments)))
	s.HandleApp("POST /repair_run/{id}/segments/abort/{segment_id}", write(http.HandlerFunc(r.abortRepairRunSegment)))
	// Go's mux refuses "/repair_run/cluster/{clusterName}" next to "/repair_run/{id}/segments"
	// (neither is more specific), so the cluster route takes any first segment and answers 404
	// when it is not "cluster". Jersey also prefers /{id}/segments (more literal characters):
	// GET /repair_run/cluster/segments is a bad UUID, 404, in both.
	// Deviation: another method on /repair_run/<x>/<y> is 405 in Go, 404 in Java.
	s.HandleApp("GET /repair_run/{cluster}/{clusterName}", read(http.HandlerFunc(r.getRepairRunsForCluster)))
}

// repairRunURI is the Location of a run: <base>/repair_run/<id>.
//
// Java: RepairRunResource.buildRepairRunUri
func repairRunURI(req *http.Request, id core.UUID) string {
	return requestBaseURI(req) + "/repair_run/" + id.String()
}

// writeJSONText answers a resource's String entity: msg as is, with the resource's
// @Produces(APPLICATION_JSON) content type.
func writeJSONText(w http.ResponseWriter, status int, msg string) {
	writeText(w, status, "application/json", msg)
}

// isUncaughtServiceError reports the service errors that are Java runtime exceptions
// (IllegalStateException, IllegalArgumentException), which a resource catching only
// ReaperException lets through to Dropwizard's 500.
func isUncaughtServiceError(err error) bool {
	var ise *service.IllegalStateError
	var iae *service.IllegalArgumentError
	return errors.As(err, &ise) || errors.As(err, &iae)
}

// addRepairRun creates a repair run without starting it, and answers 201 with its
// RepairRunStatus and Location.
//
// Java: RepairRunResource.addRepairRun
func (r *repairRunResource) addRepairRun(w http.ResponseWriter, req *http.Request) {
	ctx := req.Context()
	q := req.URL.Query()
	if !queryIntsParse(q, addRepairIntParams...) {
		writeStatusError(w, http.StatusNotFound) // Jersey: a @QueryParam that fails conversion
		return
	}
	status, msg, err := checkRequestForAddRepair(ctx, r.appCtx, q)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	if status != 0 {
		writeJSONText(w, status, msg)
		return
	}

	clusterName, _ := optString(q, "clusterName")
	keyspace, _ := optString(q, "keyspace")
	owner, _ := optString(q, "owner")
	cluster, err := r.appCtx.Storage.ClusterDao().GetCluster(ctx, core.ToSymbolicName(clusterName))
	if errors.Is(err, storage.ErrNotFound) {
		writeJSONText(w, http.StatusNotFound, `Cluster "`+clusterName+`" not found`)
		return
	}
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}

	// reaperError answers a ReaperException caught by the outer catch: 500 with its message.
	reaperError := func(err error) {
		if isUncaughtServiceError(err) {
			writeInternalError(w, r.exceptions, err)
			return
		}
		r.logger.Error(err.Error(), "error", err)
		writeJSONText(w, http.StatusInternalServerError, err.Error())
	}
	// parsed answers 404 with an IllegalArgumentException's message, else the outer catch.
	parsed := func(err error) bool {
		if err == nil {
			return true
		}
		var iae *service.IllegalArgumentError
		if errors.As(err, &iae) {
			r.logger.Error(iae.Message)
			writeJSONText(w, http.StatusNotFound, iae.Message)
			return false
		}
		reaperError(err)
		return false
	}
	tablesParam, _ := optString(q, "tables")
	tableNames, err := r.repairRunService.GetTableNamesBasedOnParam(ctx, cluster, keyspace, tablesParam)
	if !parsed(err) {
		return
	}
	blacklistParam, _ := optString(q, "blacklistedTables")
	blacklistedTableNames, err := r.repairRunService.GetTableNamesBasedOnParam(ctx, cluster, keyspace, blacklistParam)
	if !parsed(err) {
		return
	}
	nodesParam, _ := optString(q, "nodes")
	nodesToRepair, err := r.repairRunService.GetNodesToRepairBasedOnParam(ctx, cluster, nodesParam)
	if !parsed(err) {
		return
	}
	datacentersParam, _ := optString(q, "datacenters")
	datacentersToRepair := service.GetDatacentersToRepairBasedOnParam(datacentersParam)

	timeout, hasTimeout, _ := optInt(q, "timeout")
	if !hasTimeout {
		timeout = r.appCtx.Config.HangingRepairTimeoutMins
	}
	forceParam, _ := optString(q, "force")
	force := strings.EqualFold(forceParam, "true") // Boolean.parseBoolean; absent is false
	subrangeStr, hasSubrange := optString(q, "subrangeIncrementalRepair")
	subrangeIncrementalRepair := r.getSubrangeIncrementalRepair(subrangeStr, hasSubrange)
	incrementalStr, hasIncremental := optString(q, "incrementalRepair")
	incrementalRepair := r.getIncrementalRepair(incrementalStr, hasIncremental)
	repairThreadCount, hasThreads, _ := optInt(q, "repairThreadCount")
	if !hasThreads {
		repairThreadCount = defaultRepairThreadCount
	}

	builder := core.NewRepairUnitBuilder().
		WithClusterName(cluster.Name).
		WithKeyspaceName(keyspace).
		WithColumnFamilies(tableNames).
		WithIncrementalRepair(incrementalRepair).
		WithSubrangeIncrementalRepair(subrangeIncrementalRepair).
		WithNodes(nodesToRepair).
		WithDatacenters(datacentersToRepair).
		WithBlacklistedTables(blacklistedTableNames).
		WithRepairThreadCount(repairThreadCount).
		WithTimeout(timeout)

	theRepairUnit, found, err := r.repairUnitService.GetOrCreateRepairUnit(ctx, cluster, builder, force)
	if err != nil {
		writeInternalError(w, r.exceptions, err) // Java: runtime exceptions, not caught
		return
	}
	if !found {
		writeJSONText(w, http.StatusConflict, "An existing repair unit conflicts with your repair run.")
		return
	}
	if theRepairUnit.IncrementalRepair != incrementalRepair && theRepairUnit.SubrangeIncrementalRepair != subrangeIncrementalRepair {
		writeJSONText(w, http.StatusConflict, fmt.Sprintf(
			"A repair unit %s already exist for the same cluster/keyspace/tables"+
				" but with a different incremental repair value. Requested value %t | Existing value: %t",
			theRepairUnit.ID, incrementalRepair, theRepairUnit.IncrementalRepair))
		return
	}

	parallelism := r.appCtx.Config.RepairParallelism
	if p, ok := optString(q, "repairParallelism"); ok {
		r.logger.Debug(fmt.Sprintf("using given repair parallelism %s instead of configured value %s", p, r.appCtx.Config.RepairParallelism.Name()))
		parallelism, _ = core.ParseRepairParallelism(strings.ToUpper(p)) // checked above
	}
	if incrementalRepair || subrangeIncrementalRepair {
		parallelism = core.RepairParallelismParallel
	}

	intensityStr, hasIntensity := optString(q, "intensity")
	intensity := r.getIntensity(intensityStr, hasIntensity)
	segmentCountPerNode, hasSegments, _ := optInt(q, "segmentCountPerNode")
	segments := r.getSegments(segmentCountPerNode, hasSegments, subrangeIncrementalRepair, incrementalRepair)
	var cause *string
	if c, ok := optString(q, "cause"); ok {
		cause = &c
	}
	newRepairRun, err := r.repairRunService.RegisterRepairRun(ctx, cluster, theRepairUnit, cause, owner,
		segments, parallelism, intensity, false)
	if err != nil {
		reaperError(err)
		return
	}
	w.Header().Set("Location", repairRunURI(req, newRepairRun.ID))
	_ = writeJSON(w, http.StatusCreated, view.NewRepairRunStatus(newRepairRun, theRepairUnit, 0, r.appCtx.Clock.Now()))
}

// getRun reads the path's run. It answers Jersey's 404 for a bad UUID, Java's 404 text for an
// unknown run and Dropwizard's 500 for a storage error; ok is then false.
func (r *repairRunResource) getRun(w http.ResponseWriter, req *http.Request, id core.UUID) (core.RepairRun, bool) {
	run, found, err := r.repairRunDao.GetRepairRun(req.Context(), id)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return core.RepairRun{}, false
	}
	if !found {
		writeJSONText(w, http.StatusNotFound, "repair run "+id.String()+" doesn't exist")
		return core.RepairRun{}, false
	}
	return run, true
}

// modifyRunState starts, pauses, resumes, retries or aborts a run. The same state is 204, an
// unsupported transition 409.
//
// Java: RepairRunResource.modifyRunState
func (r *repairRunResource) modifyRunState(w http.ResponseWriter, req *http.Request) {
	repairRunID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	stateStr := req.PathValue("state")
	r.logger.Info(fmt.Sprintf("modify repair run state called with: id = %s, state = Optional[%s]", repairRunID, stateStr))
	// Java's missing-state branch cannot happen: the route needs a non-empty segment.
	repairRun, ok := r.getRun(w, req, repairRunID)
	if !ok {
		return
	}
	newState, msg := parseRunState(stateStr)
	if msg != "" {
		writeJSONText(w, http.StatusBadRequest, msg)
		return
	}
	oldState := repairRun.RunState
	location := repairRunURI(req, repairRun.ID)
	if oldState == newState {
		// Java sets the entity `given "state" … is same as the current run state` on a 204,
		// which Jersey drops; the Content-Type stays.
		w.Header().Set("Content-Type", "application/json")
		writeLocation(w, http.StatusNoContent, location)
		return
	}
	if isStarting(oldState, newState) || isResuming(oldState, newState) || isRetrying(oldState, newState) {
		repairing, err := r.isUnitAlreadyRepairing(req.Context(), repairRun)
		if err != nil {
			writeInternalError(w, r.exceptions, err)
			return
		}
		if repairing {
			errMsg := "repair unit already has run " + repairRun.RepairUnitID.String() + " in RUNNING state"
			r.logger.Error(errMsg)
			writeJSONText(w, http.StatusConflict, errMsg)
			return
		}
	}

	var transition func(context.Context, core.RepairRun) (core.RepairRun, error)
	manager := r.appCtx.RepairManager
	switch {
	case isStarting(oldState, newState):
		r.logger.Info(fmt.Sprintf("Starting run %s", repairRun.ID))
		transition = manager.StartRepairRun
	case isPausing(oldState, newState):
		r.logger.Info(fmt.Sprintf("Pausing run %s", repairRun.ID))
		transition = manager.PauseRepairRun
	case isResuming(oldState, newState) || isRetrying(oldState, newState):
		r.logger.Info(fmt.Sprintf("Resuming run %s", repairRun.ID))
		transition = manager.StartRepairRun
	case isAborting(oldState, newState):
		r.logger.Info(fmt.Sprintf("Aborting run %s", repairRun.ID))
		transition = manager.AbortRepairRun
	default:
		errMsg := fmt.Sprintf("Transition %s->%s not supported.", oldState, newState)
		r.logger.Error(errMsg)
		writeJSONText(w, http.StatusConflict, errMsg)
		return
	}
	// Java: startRun, pauseRun, resumeRun, abortRun. A ReaperException (or the builder's
	// IllegalStateException, e.g. aborting a NOT_STARTED run) is not caught.
	newRun, err := transition(req.Context(), repairRun)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	writeLocation(w, http.StatusOK, repairRunURI(req, newRun.ID))
}

// modifyRunIntensity changes the intensity of a PAUSED or NOT_STARTED run.
//
// Java: RepairRunResource.modifyRunIntensity
func (r *repairRunResource) modifyRunIntensity(w http.ResponseWriter, req *http.Request) {
	repairRunID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	intensityStr := req.PathValue("intensity")
	r.logger.Info(fmt.Sprintf("modify repair run intensity called with: id = %s, state = Optional[%s]", repairRunID, intensityStr))
	intensity, msg := parseIntensity(intensityStr)
	if msg != "" {
		writeJSONText(w, http.StatusBadRequest, msg)
		return
	}
	repairRun, ok := r.getRun(w, req, repairRunID)
	if !ok {
		return
	}
	if repairRun.RunState != core.RunStatePaused && repairRun.RunState != core.RunStateNotStarted {
		writeJSONText(w, http.StatusConflict, "repair run must first be paused")
		return
	}
	// Java: updateRunIntensity
	r.logger.Info(fmt.Sprintf("Editing run %s", repairRun.ID))
	newRun, err := r.appCtx.RepairManager.UpdateRepairRunIntensity(req.Context(), repairRun, intensity)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	writeLocation(w, http.StatusOK, repairRunURI(req, newRun.ID))
}

// isUnitAlreadyRepairing reports whether another run of repairRun's unit is RUNNING.
//
// Java: RepairRunResource.isUnitAlreadyRepairing
func (r *repairRunResource) isUnitAlreadyRepairing(ctx context.Context, repairRun core.RepairRun) (bool, error) {
	runs, err := r.repairRunDao.GetRepairRunsForUnit(ctx, repairRun.RepairUnitID)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(runs, func(run core.RepairRun) bool {
		return run.ID != repairRun.ID && run.RunState == core.RunStateRunning
	}), nil
}

// getRepairRun answers the run's RepairRunStatus.
//
// Java: RepairRunResource.getRepairRun
func (r *repairRunResource) getRepairRun(w http.ResponseWriter, req *http.Request) {
	repairRunID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	r.logger.Debug(fmt.Sprintf("get repair_run called with: id = %s", repairRunID))
	repairRun, ok := r.getRun(w, req, repairRunID)
	if !ok {
		return
	}
	status, err := r.getRepairRunStatus(req.Context(), repairRun)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	_ = writeJSON(w, http.StatusOK, status)
}

// getRepairRunSegments answers the run's segments, in storage order.
//
// Java: RepairRunResource.getRepairRunSegments
func (r *repairRunResource) getRepairRunSegments(w http.ResponseWriter, req *http.Request) {
	repairRunID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	r.logger.Debug(fmt.Sprintf("get repair_run called with: id = %s", repairRunID))
	if _, ok := r.getRun(w, req, repairRunID); !ok {
		return
	}
	segments, err := r.appCtx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(req.Context(), repairRunID)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	out := make([]view.RepairSegmentJSON, 0, len(segments))
	for _, seg := range segments {
		out = append(out, view.NewRepairSegmentJSON(seg))
	}
	_ = writeJSON(w, http.StatusOK, out)
}

// abortRepairRunSegment aborts a segment of a RUNNING or PAUSED run and answers it.
//
// Java: RepairRunResource.abortRepairRunSegment
func (r *repairRunResource) abortRepairRunSegment(w http.ResponseWriter, req *http.Request) {
	repairRunID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	segmentID, ok := pathUUID(w, req, "segment_id")
	if !ok {
		return
	}
	r.logger.Debug(fmt.Sprintf("abort segment called with: run id = %s and segment id = %s", repairRunID, segmentID))
	repairRun, ok := r.getRun(w, req, repairRunID)
	if !ok {
		return
	}
	if repairRun.RunState != core.RunStateRunning && repairRun.RunState != core.RunStatePaused {
		writeJSONText(w, http.StatusConflict, "Cannot abort segment on repair run with status "+repairRun.RunState.String())
		return
	}
	segment, err := r.appCtx.RepairManager.AbortSegment(req.Context(), repairRunID, segmentID)
	var re *core.ReaperError
	switch {
	case err == nil:
		_ = writeJSON(w, http.StatusOK, view.NewRepairSegmentJSON(segment))
	case errors.As(err, &re) && re.Message != noValuePresent:
		writeJSONText(w, http.StatusConflict, "Cannot abort segment "+re.Message)
	default:
		// Java: Optional.get()'s NoSuchElementException (RGO-30 note) or a storage
		// RuntimeException, neither caught.
		writeInternalError(w, r.exceptions, err)
	}
}

// noValuePresent is the message the engine gives Java's Optional.get() failures.
const noValuePresent = "No value present"

// getRepairRunsForCluster answers the cluster's runs, RUNNING, PAUSED and NOT_STARTED first,
// at most limit.
//
// Java: RepairRunResource.getRepairRunsForCluster
func (r *repairRunResource) getRepairRunsForCluster(w http.ResponseWriter, req *http.Request) {
	if req.PathValue("cluster") != "cluster" {
		writeStatusError(w, http.StatusNotFound) // no such route (see registerRepairRunResource)
		return
	}
	clusterName := req.PathValue("clusterName")
	limit, hasLimit, ok := optInt(req.URL.Query(), "limit")
	if !ok {
		writeStatusError(w, http.StatusNotFound) // Jersey: a @QueryParam that fails conversion
		return
	}
	r.logger.Debug(fmt.Sprintf("get repair run for cluster called with: cluster_name = %s", clusterName))
	repairRuns, err := r.prioritisedRuns(req.Context(), clusterName, limit, hasLimit)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	repairRunViews := make([]view.RepairRunStatus, 0, len(repairRuns))
	for _, repairRun := range repairRuns {
		status, err := r.getRepairRunStatus(req.Context(), repairRun)
		if err != nil {
			writeInternalError(w, r.exceptions, err)
			return
		}
		repairRunViews = append(repairRunViews, status)
	}
	_ = writeJSON(w, http.StatusOK, repairRunViews)
}

// errNegativeLimit is Java's subList(0, negative) failure in
// getRepairRunsForClusterPrioritiseRunning (an IllegalArgumentException).
var errNegativeLimit = errors.New("negative limit")

// prioritisedRuns is repairRunDao.getRepairRunsForClusterPrioritiseRunning(name, limit) with
// Java's Optional limit: absent is the DAO default (1000), 0 is none, negative fails. The Go DAO
// maps every limit <= 0 to 1000, so 0 and negative are handled here (RGO-09 note).
func (r *repairRunResource) prioritisedRuns(ctx context.Context, clusterName string, limit int, hasLimit bool) ([]core.RepairRun, error) {
	switch {
	case hasLimit && limit < 0:
		return nil, errNegativeLimit
	case hasLimit && limit == 0:
		return nil, nil
	case !hasLimit:
		limit = 0 // the DAO default
	}
	return r.repairRunDao.GetRepairRunsForClusterPrioritiseRunning(ctx, clusterName, limit)
}

// getRepairRunStatus is the run's RepairRunStatus with its DONE segment count.
//
// Java: RepairRunResource.getRepairRunStatus
func (r *repairRunResource) getRepairRunStatus(ctx context.Context, repairRun core.RepairRun) (view.RepairRunStatus, error) {
	repairUnit, err := r.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, repairRun.RepairUnitID)
	if err != nil {
		return view.RepairRunStatus{}, err
	}
	segmentsRepaired, err := r.getSegmentAmountForRepairRun(ctx, repairRun.ID)
	if err != nil {
		return view.RepairRunStatus{}, err
	}
	return view.NewRepairRunStatus(repairRun, repairUnit, segmentsRepaired, r.appCtx.Clock.Now()), nil
}

// getSegmentAmountForRepairRun is the run's DONE segment count.
//
// Java: RepairRunResource.getSegmentAmountForRepairRun
func (r *repairRunResource) getSegmentAmountForRepairRun(ctx context.Context, repairRunID core.UUID) (int, error) {
	return r.appCtx.Storage.RepairSegmentDao().GetSegmentAmountForRepairRunWithState(ctx, repairRunID, core.SegmentStateDone)
}

// listRepairRuns answers the runs of one cluster (cluster_name) or of all, filtered by state and
// keyspace, not terminated first, at most limit before the state filter.
//
// Java: RepairRunResource.listRepairRuns
func (r *repairRunResource) listRepairRuns(w http.ResponseWriter, req *http.Request) {
	ctx := req.Context()
	q := req.URL.Query()
	limit, hasLimit, ok := optInt(q, "limit")
	if !ok {
		writeStatusError(w, http.StatusNotFound) // Jersey: a @QueryParam that fails conversion
		return
	}
	state, hasState := optString(q, "state")
	clusterParam, hasCluster := optString(q, "cluster_name")
	keyspace, hasKeyspace := optString(q, "keyspace_name")

	desiredStates, ok := splitStateParam(state, hasState)
	if !ok {
		// Deviation: Java's Response.status(BAD_REQUEST).build() has no entity, so Jetty writes
		// its HTML error page (text/html); Go answers Jersey's JSON 400, as for the admin 404
		// (RGO-35) and the 405s (RGO-42).
		writeStatusError(w, http.StatusBadRequest)
		return
	}

	var clusters []core.Cluster
	if hasCluster && clusterParam != "all" {
		foundCluster, err := r.appCtx.Storage.ClusterDao().GetCluster(ctx, clusterParam)
		if errors.Is(err, storage.ErrNotFound) {
			writeJSONText(w, http.StatusNotFound, `Cluster "`+clusterParam+`" not found`)
			return
		}
		if err != nil {
			r.failedFindCluster(w, clusterParam, hasCluster, err)
			return
		}
		clusters = []core.Cluster{foundCluster}
	} else {
		var err error
		if clusters, err = r.appCtx.Storage.ClusterDao().GetClusters(ctx); err != nil {
			writeInternalError(w, r.exceptions, err)
			return
		}
	}

	var repairRuns []core.RepairRun
	for _, clstr := range clusters {
		runs, err := r.prioritisedRuns(ctx, clstr.Name, limit, hasLimit)
		if err != nil {
			r.failedFindCluster(w, clusterParam, hasCluster, err)
			return
		}
		repairRuns = append(repairRuns, runs...)
	}
	service.SortByRunState(repairRuns)
	if !hasLimit {
		limit = 1000
	}
	if limit < 0 { // Java: subList(0, negative), even with no cluster
		r.failedFindCluster(w, clusterParam, hasCluster, errNegativeLimit)
		return
	}
	statuses, err := r.getRunStatuses(ctx, repairRuns[:min(len(repairRuns), limit)], desiredStates)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	runStatuses := make([]view.RepairRunStatus, 0, len(statuses))
	for _, s := range statuses {
		if !hasKeyspace || (s.KeyspaceName != nil && *s.KeyspaceName == keyspace) {
			runStatuses = append(runStatuses, s)
		}
	}
	_ = writeJSON(w, http.StatusOK, runStatuses)
}

// failedFindCluster is listRepairRuns' catch of an IllegalArgumentException (a negative limit
// or a storage failure): 500 "Failed find cluster <cluster_name>". Without cluster_name, Java's
// cluster.get() in the catch throws NoSuchElementException: Dropwizard's 500.
func (r *repairRunResource) failedFindCluster(w http.ResponseWriter, clusterParam string, hasCluster bool, err error) {
	if !hasCluster {
		writeInternalError(w, r.exceptions, err)
		return
	}
	r.logger.Error("Failed find cluster "+clusterParam, "error", err)
	writeJSONText(w, http.StatusInternalServerError, "Failed find cluster "+clusterParam)
}

// getRunStatuses is the RepairRunStatus of each run whose state name is desired (all when
// desiredStates is empty); segmentsRepaired is the segment count of a DONE run, else its DONE
// segment count.
//
// Java: RepairRunResource.getRunStatuses
func (r *repairRunResource) getRunStatuses(ctx context.Context, runs []core.RepairRun, desiredStates map[string]struct{}) ([]view.RepairRunStatus, error) {
	runStatuses := []view.RepairRunStatus{}
	for _, run := range runs {
		if _, desired := desiredStates[run.RunState.String()]; len(desiredStates) > 0 && !desired {
			continue
		}
		runsUnit, err := r.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, run.RepairUnitID)
		if err != nil {
			return nil, err
		}
		segmentsRepaired := run.SegmentCount
		if run.RunState != core.RunStateDone {
			if segmentsRepaired, err = r.getSegmentAmountForRepairRun(ctx, run.ID); err != nil {
				return nil, err
			}
		}
		runStatuses = append(runStatuses, view.NewRepairRunStatus(run, runsUnit, segmentsRepaired, r.appCtx.Clock.Now()))
	}
	return runStatuses, nil
}

// deleteRepairRun deletes a run that is not RUNNING, has no RUNNING segment and belongs to owner
// (compared case-insensitively), with its segments: 202 with no body.
//
// Java: RepairRunResource.deleteRepairRun
func (r *repairRunResource) deleteRepairRun(w http.ResponseWriter, req *http.Request) {
	ctx := req.Context()
	runID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	owner, hasOwner := optString(req.URL.Query(), "owner")
	r.logger.Info(fmt.Sprintf("delete repair run called with runId: %s, and owner: %s", runID, javaOptional(owner, hasOwner)))
	if !hasOwner {
		writeJSONText(w, http.StatusBadRequest, `required query parameter "owner" is missing`)
		return
	}
	runToDelete, found, err := r.repairRunDao.GetRepairRun(ctx, runID)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	if found {
		if runToDelete.RunState == core.RunStateRunning {
			writeJSONText(w, http.StatusConflict, `Repair run with id "`+runID.String()+`" is currently running, and must be stopped before deleting`)
			return
		}
		if !strings.EqualFold(runToDelete.Owner, owner) {
			writeJSONText(w, http.StatusConflict, fmt.Sprintf("Repair run %s is not owned by the user you defined %s", runID, owner))
			return
		}
		running, err := r.appCtx.Storage.RepairSegmentDao().GetSegmentAmountForRepairRunWithState(ctx, runID, core.SegmentStateRunning)
		if err != nil {
			writeInternalError(w, r.exceptions, err)
			return
		}
		if running > 0 {
			writeJSONText(w, http.StatusConflict, fmt.Sprintf("Repair run %s has running segments, which must finish before deleting", runID))
			return
		}
		if _, _, err := r.repairRunDao.DeleteRepairRun(ctx, runID); err != nil {
			writeInternalError(w, r.exceptions, err)
			return
		}
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusAccepted)
		return
	}
	// safety clean, in case of zombie segments; Java ignores any RuntimeException
	_, _, _ = r.repairRunDao.DeleteRepairRun(ctx, runID)
	// Java's message keeps a literal "%s" (string concatenation, not a format).
	writeJSONText(w, http.StatusNotFound, "Repair run %s"+runID.String()+" not found")
}

// purgeRepairRuns purges old runs and answers how many were deleted, a bare JSON integer.
//
// Java: RepairRunResource.purgeRepairRuns
func (r *repairRunResource) purgeRepairRuns(w http.ResponseWriter, req *http.Request) {
	purgedRepairs, err := service.NewPurgeService(r.appCtx, r.repairRunDao).PurgeDatabase(req.Context())
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	writeJSONText(w, http.StatusOK, strconv.Itoa(purgedRepairs))
}
