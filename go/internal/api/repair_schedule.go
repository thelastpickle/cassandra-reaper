package api

// Java member                              | Go member                          | Notes
// RepairScheduleResource                   | repairScheduleResource             | One per server, built by registerResources with its shared services.
// context, repairUnitService, repairScheduleService, repairRunService | appCtx, repairUnitService, repairScheduleService, repairRunService |
// context.schedulingManager                | schedulingManager                  | Options.SchedulingManager: AppContext's is only the completion-listener interface.
// buildRepairScheduleUri                   | repairScheduleURI                  |
// isPausing, isResuming                    | isSchedulePausing, isScheduleResuming |
// applyRepairPatchParams                   | applyRepairPatchParams             | Omitted adaptive / threshold keep the stored value (deviation, see there).
// addRepairSchedule (both)                 | addRepairSchedule, storeRepairSchedule |
// getDaysBetween, getSegmentCount, isIncrementalRepair, getIntensity | same names |
// getNextActivationTime                    | getNextActivationTime (trigger_time.go) |
// getRepairScheduleStatus                  | repairScheduleStatus               |
// getScheduleList                          | getScheduleList                    |

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
)

// addScheduleIntParams are POST /repair_schedule's Optional<Integer> query parameters.
var addScheduleIntParams = []string{"segmentCountPerNode", "scheduleDaysBetween", "repairThreadCount", "timeout", "percentUnrepairedThreshold"}

// repairScheduleResource serves /repair_schedule.
//
// Java: RepairScheduleResource
type repairScheduleResource struct {
	appCtx                *service.AppContext
	repairUnitService     *service.RepairUnitService
	repairScheduleService *service.RepairScheduleService
	repairRunService      *service.RepairRunService
	schedulingManager     *service.SchedulingManager // nil: PUT answers Dropwizard's 500
	logger                *slog.Logger
	// location is the zone of trigger times given without an offset and of the default next
	// activation (Java: the JVM's default zone).
	location *time.Location
}

// registerRepairScheduleResource registers the routes of RepairScheduleResource with their
// @RolesAllowed.
func registerRepairScheduleResource(s *Server, r *repairScheduleResource) {
	write := s.Auth().RolesAllowed("operator")
	s.HandleApp("POST /repair_schedule", write(http.HandlerFunc(r.addRepairSchedule)))
}

// repairScheduleURI is the Location of a schedule: <base>/repair_schedule/<id>.
//
// Java: RepairScheduleResource.buildRepairScheduleUri
func repairScheduleURI(req *http.Request, id core.UUID) string {
	return requestBaseURI(req) + "/repair_schedule/" + id.String()
}

// addRepairSchedule creates a repair schedule: 201 with its Location and no body; 204 with the
// Location of an identical or equivalent schedule; 409 with the Location of a conflicting one.
//
// Java: RepairScheduleResource.addRepairSchedule (the resource method)
func (r *repairScheduleResource) addRepairSchedule(w http.ResponseWriter, req *http.Request) {
	ctx := req.Context()
	q := req.URL.Query()
	if !queryIntsParse(q, addScheduleIntParams...) {
		writeStatusError(w, http.StatusNotFound) // Jersey: a @QueryParam that fails conversion
		return
	}
	status, msg, err := checkRequestForAddRepair(ctx, r.appCtx, q)
	if err != nil {
		writeInternalError(w, r.logger, err)
		return
	}
	if status != 0 {
		writeJSONText(w, status, msg)
		return
	}

	triggerTime, hasTriggerTime := optString(q, "scheduleTriggerTime")
	nextActivation, err := getNextActivationTime(triggerTime, hasTriggerTime, r.appCtx.Clock.Now(), r.location)
	if err != nil {
		r.logger.Info(fmt.Sprintf("cannot parse data string: %s", triggerTime), "error", err)
		writeJSONText(w, http.StatusBadRequest, "invalid schedule_trigger_time")
		return
	}
	if nextActivation.Before(r.appCtx.Clock.Now().Add(-15 * time.Minute)) {
		writeJSONText(w, http.StatusBadRequest,
			"given schedule_trigger_time is too far in the past: "+jodaDateTimeNoMillis(nextActivation))
		return
	}
	scheduleDaysBetween, hasDaysBetween, _ := optInt(q, "scheduleDaysBetween")
	if !hasDaysBetween {
		writeJSONText(w, http.StatusBadRequest, "missing required parameter: scheduleDaysBetween")
		return
	}

	clusterName, _ := optString(q, "clusterName")
	keyspace, _ := optString(q, "keyspace")
	owner, _ := optString(q, "owner")
	cluster, err := r.appCtx.Storage.ClusterDao().GetCluster(ctx, core.ToSymbolicName(clusterName))
	if err != nil {
		writeInternalError(w, r.logger, err) // checked by checkRequestForAddRepair; Java does not catch
		return
	}

	// parsed answers 404 with an IllegalArgumentException's message; any other error is the
	// outer catch of ReaperException (500 with its message) or, for a runtime one, Dropwizard's 500.
	parsed := func(err error) bool {
		if err == nil {
			return true
		}
		var iae *service.IllegalArgumentError
		switch {
		case errors.As(err, &iae):
			r.logger.Error(iae.Message)
			writeJSONText(w, http.StatusNotFound, iae.Message)
		case isUncaughtServiceError(err):
			writeInternalError(w, r.logger, err)
		default:
			r.logger.Error(err.Error(), "error", err)
			writeJSONText(w, http.StatusInternalServerError, err.Error())
		}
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

	incrementalStr, hasIncremental := optString(q, "incrementalRepair")
	subrangeStr, hasSubrange := optString(q, "subrangeIncrementalRepair")
	incremental := r.isIncrementalRepair(incrementalStr, hasIncremental) || r.isIncrementalRepair(subrangeStr, hasSubrange)
	parallelism := r.appCtx.Config.RepairParallelism
	if p, ok := optString(q, "repairParallelism"); ok {
		r.logger.Debug(fmt.Sprintf("using given repair parallelism %s over configured value %s", p, parallelism.Name()))
		parallelism, _ = core.ParseRepairParallelism(strings.ToUpper(p)) // checked by checkRequestForAddRepair
	}
	if parallelism != core.RepairParallelismParallel && incremental {
		writeJSONText(w, http.StatusBadRequest, "Incremental repairs only supports PARALLEL parallelism mode.")
		return
	}
	percentUnrepairedThreshold, hasThreshold, _ := optInt(q, "percentUnrepairedThreshold")
	if !hasThreshold {
		percentUnrepairedThreshold = -1
	}
	if percentUnrepairedThreshold > 0 && !incremental {
		writeJSONText(w, http.StatusBadRequest,
			"Triggering schedules on % unrepaired threshold is only allowed for incremental repairs.")
		return
	}

	// explicitly force a schedule even if the schedule conflicts
	forceParam, _ := optString(q, "force")
	force := strings.EqualFold(forceParam, "true") // Boolean.parseBoolean; absent is false
	timeout, hasTimeout, _ := optInt(q, "timeout")
	if !hasTimeout {
		timeout = r.appCtx.Config.HangingRepairTimeoutMins
	}
	adaptiveParam, _ := optString(q, "adaptive")
	adaptive := strings.EqualFold(adaptiveParam, "true")
	subrangeIncremental := r.isIncrementalRepair(subrangeStr, hasSubrange)
	repairThreadCount, hasThreads, _ := optInt(q, "repairThreadCount")
	if !hasThreads {
		repairThreadCount = defaultRepairThreadCount
	}
	unitBuilder := core.NewRepairUnitBuilder().
		WithClusterName(cluster.Name).
		WithKeyspaceName(keyspace).
		WithColumnFamilies(tableNames).
		WithIncrementalRepair(incremental).
		WithSubrangeIncrementalRepair(subrangeIncremental).
		WithNodes(nodesToRepair).
		WithDatacenters(datacentersToRepair).
		WithBlacklistedTables(blacklistedTableNames).
		WithRepairThreadCount(repairThreadCount).
		WithTimeout(timeout)

	segmentCountPerNode, hasSegments, _ := optInt(q, "segmentCountPerNode")
	intensityStr, hasIntensity := optString(q, "intensity")
	r.storeRepairSchedule(w, req, cluster, unitBuilder, r.getDaysBetween(scheduleDaysBetween, hasDaysBetween), owner,
		parallelism, incremental, nextActivation, r.getSegmentCount(segmentCountPerNode, hasSegments),
		r.getIntensity(intensityStr, hasIntensity), force, adaptive, percentUnrepairedThreshold)
}

// storeRepairSchedule answers an identical or conflicting schedule, or stores a new one.
//
// Java: RepairScheduleResource.addRepairSchedule (the private method)
func (r *repairScheduleResource) storeRepairSchedule(w http.ResponseWriter, req *http.Request, cluster core.Cluster,
	unitBuilder core.RepairUnitBuilder, days int, owner string, parallel core.RepairParallelism, incremental bool,
	next time.Time, segments int, intensity float64, force, adaptive bool, percentUnrepairedThreshold int) {
	ctx := req.Context()
	conflictingRepairSchedule, found, err := r.repairScheduleService.IdenticalRepairUnit(ctx, cluster, unitBuilder)
	if err != nil {
		writeInternalError(w, r.logger, err)
		return
	}
	if found {
		writeLocation(w, http.StatusNoContent, repairScheduleURI(req, conflictingRepairSchedule.ID))
		return
	}

	existingSchedule, found, err := r.repairScheduleService.ConflictingRepairSchedule(ctx, cluster, unitBuilder)
	if err != nil {
		writeInternalError(w, r.logger, err)
		return
	}
	if found {
		if existingSchedule.DaysBetween == days && existingSchedule.Owner == owner && existingSchedule.RepairParallelism == parallel {
			writeLocation(w, http.StatusNoContent, repairScheduleURI(req, existingSchedule.ID))
			return
		}
		if !force {
			msg := fmt.Sprintf("A repair schedule already exists for cluster \"%s\", keyspace \"%s\", and column families: %s",
				cluster.Name, unitBuilder.KeyspaceName, javaSetString(unitBuilder.ColumnFamilies))
			w.Header().Set("Location", repairScheduleURI(req, existingSchedule.ID))
			writeJSONText(w, http.StatusConflict, msg)
			return
		}
	}

	unit, found, err := r.repairUnitService.GetOrCreateRepairUnit(ctx, cluster, unitBuilder, force)
	if err != nil {
		writeInternalError(w, r.logger, err) // Java: runtime exceptions, not caught
		return
	}
	if !found {
		// Java sets an entity on this 204, which Jersey drops; the Content-Type stays. Not
		// reachable through the API: the conflicting-schedule check above refuses the same units.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	// Java: two Preconditions.checkState, whose IllegalStateException is not caught.
	if unit.IncrementalRepair != incremental && unit.SubrangeIncrementalRepair != incremental {
		writeInternalError(w, r.logger, &service.IllegalStateError{Message: fmt.Sprintf("%t!=%t", unit.IncrementalRepair, incremental)})
		return
	}
	if percentUnrepairedThreshold > 0 && !incremental {
		writeInternalError(w, r.logger, &service.IllegalStateError{Message: "Setting a % repaired threshold can only be done on incremental schedules"})
		return
	}
	newRepairSchedule, err := r.repairScheduleService.StoreNewRepairSchedule(ctx, cluster, unit, days, next, owner,
		segments, parallel, intensity, force, adaptive, percentUnrepairedThreshold)
	if err != nil {
		writeInternalError(w, r.logger, err) // Java: no checked exception here; all are uncaught
		return
	}
	writeLocation(w, http.StatusCreated, repairScheduleURI(req, newRepairSchedule.ID))
}

// javaSetString is Java's AbstractCollection.toString of a set of names; Go sorts them.
func javaSetString(names []string) string {
	sorted := slices.Clone(names)
	slices.Sort(sorted)
	return "[" + strings.Join(sorted, ", ") + "]"
}

// getDaysBetween is the query's days between schedules, or the configured default.
//
// Java: RepairScheduleResource.getDaysBetween
func (r *repairScheduleResource) getDaysBetween(scheduleDaysBetween int, present bool) int {
	daysBetween := r.appCtx.Config.ScheduleDaysBetween
	if present {
		r.logger.Debug(fmt.Sprintf("using given schedule days between %d instead of configured value %d", scheduleDaysBetween, daysBetween))
		daysBetween = scheduleDaysBetween
	}
	return daysBetween
}

// getSegmentCount is the query's segment count per node, or 0.
//
// Java: RepairScheduleResource.getSegmentCount
func (r *repairScheduleResource) getSegmentCount(segmentCount int, present bool) int {
	segments := 0
	if present {
		r.logger.Debug(fmt.Sprintf("using given segment count %d", segmentCount))
		segments = segmentCount
	}
	return segments
}

// isIncrementalRepair is Boolean.parseBoolean of the parameter, or the configured incremental
// default (for the subrange parameter too, as in Java).
//
// Java: RepairScheduleResource.isIncrementalRepair
func (r *repairScheduleResource) isIncrementalRepair(incrementalRepairStr string, present bool) bool {
	if present {
		return strings.EqualFold(incrementalRepairStr, "true")
	}
	incrementalRepair := r.appCtx.Config.IncrementalRepair
	r.logger.Debug(fmt.Sprintf("no incremental repair given, so using default value: %t", incrementalRepair))
	return incrementalRepair
}

// getIntensity is Double.parseDouble of the parameter (already checked by parseIntensity), or the
// configured default.
//
// Java: RepairScheduleResource.getIntensity
func (r *repairScheduleResource) getIntensity(intensityStr string, present bool) float64 {
	if present {
		intensity, _ := javaParseDouble(intensityStr)
		return intensity
	}
	intensity := r.appCtx.Config.RepairIntensity
	r.logger.Debug(fmt.Sprintf("no intensity given, so using default value: %v", intensity))
	return intensity
}
