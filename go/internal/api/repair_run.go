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
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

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
	logger            *slog.Logger
}

// newRepairRunResource builds the resource on app's run DAO.
//
// Java: RepairRunResource.<init>
func newRepairRunResource(app *service.AppContext, logger *slog.Logger) *repairRunResource {
	dao := app.Storage.RepairRunDao()
	return &repairRunResource{
		appCtx:            app,
		repairUnitService: service.NewRepairUnitService(app),
		repairRunService:  service.NewRepairRunService(app, dao),
		repairRunDao:      dao,
		logger:            logger,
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
	if n, present, _ := optInt(q, "segmentCountPerNode"); present && (n < 0 || n > 1000) {
		return 400, `invalid query parameter "segmentCountPerNode", maximum value is 100000`, nil
	}
	if p, ok := optString(q, "repairParallelism"); ok {
		if msg, ok := checkRepairParallelismString(p); !ok {
			slog.Default().Error(msg)
			return 400, msg, nil
		}
	}
	if s, ok := optString(q, "intensity"); ok {
		if _, msg := parseIntensity(s); msg != "" {
			return 400, msg, nil
		}
	}
	incrementalRepairStr, hasIncremental := optString(q, "incrementalRepair")
	if hasIncremental && !isJavaBooleanString(incrementalRepairStr) {
		return 400, `invalid query parameter "incrementalRepair", expecting [True,False]`, nil
	}
	subrangeIncrementalStr, hasSubrange := optString(q, "subrangeIncrementalRepair")
	if hasSubrange && !isJavaBooleanString(subrangeIncrementalStr) {
		return 400, `invalid query parameter "subrangeIncrementalStr", expecting [True,False]`, nil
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
	checkVersion := func(minVersion, tooOld string) (int, string, error) {
		version, err := appCtx.ClusterFacade.GetCassandraVersion(ctx, cluster)
		if err != nil {
			msg := fmt.Sprintf("find version of cluster %s failed", cluster.Name)
			slog.Default().Error(msg, "error", err)
			return 500, msg, nil
		}
		if version == "" { // Java: null
			return 0, "", nil
		}
		c, err := management.VersionCompare(version, minVersion)
		if err != nil {
			// Java: versionCompare's IllegalArgumentException, caught with the cluster lookup's.
			return 404, `No cluster found with name "` + clusterName + `"`, nil
		}
		if c < 0 {
			return 400, tooOld, nil
		}
		return 0, "", nil
	}
	if hasSubrange && strings.EqualFold(subrangeIncrementalStr, "true") {
		if status, msg, err := checkVersion("4.0.0", "Subrange incremental repair does not work with Cassandra versions before 4.0.0"); status != 0 || err != nil {
			return status, msg, err
		}
	} else if hasIncremental && strings.EqualFold(incrementalRepairStr, "true") {
		if status, msg, err := checkVersion("2.1.0", "Incremental repair does not work with Cassandra versions before 2.1"); status != 0 || err != nil {
			return status, msg, err
		}
	}

	_, hasTables := optString(q, "tables")
	if _, hasBlacklist := optString(q, "blacklistedTables"); hasTables && hasBlacklist {
		return 400, "invalid to specify a table list and a blacklist", nil
	}
	if force, ok := optString(q, "force"); ok && !isJavaBooleanString(force) {
		return 400, `invalid query parameter "force", expecting [True,False]`, nil
	}
	if timeout, present, _ := optInt(q, "timeout"); present && timeout == 0 {
		return 400, `invalid query parameter "timeout", should be higher than 0`, nil
	}
	return 0, "", nil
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
			slog.Default().Warn(fmt.Sprintf("Listing repair runs called with erroneous states: %s", state), "error", err)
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
