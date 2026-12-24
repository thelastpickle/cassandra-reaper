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
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// repairScheduleResourceLogger is the Java logger of RepairScheduleResource.
const repairScheduleResourceLogger = "io.cassandrareaper.resources.RepairScheduleResource"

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
	repairScheduleDao     storage.RepairScheduleDAO  // Java: context.storage.getRepairScheduleDao()
	schedulingManager     *service.SchedulingManager // nil: PUT answers Dropwizard's 500
	logger                *slog.Logger               // RepairScheduleResource
	exceptions            *slog.Logger               // LoggingExceptionMapper
	// location is the zone of trigger times given without an offset and of the default next
	// activation (Java: the JVM's default zone).
	location *time.Location
}

// registerRepairScheduleResource registers the routes of RepairScheduleResource with their
// @RolesAllowed.
func registerRepairScheduleResource(s *Server, r *repairScheduleResource) {
	read := s.Auth().RolesAllowed("user", "operator")
	write := s.Auth().RolesAllowed("operator")
	s.HandleApp("POST /repair_schedule", write(http.HandlerFunc(r.addRepairSchedule)))
	s.HandleApp("PUT /repair_schedule/{id}", write(http.HandlerFunc(r.modifyState)))
	// Jersey checks @Consumes while matching the resource, before the auth filters.
	s.HandleApp("PATCH /repair_schedule/{id}", consumesJSON(write(http.HandlerFunc(r.patchRepairSchedule))))
	s.HandleApp("GET /repair_schedule/{id}", read(http.HandlerFunc(r.getRepairSchedule)))
	s.HandleApp("POST /repair_schedule/start/{id}", write(http.HandlerFunc(r.startRepairSchedule)))
	s.HandleApp("GET /repair_schedule/cluster/{cluster_name}", read(http.HandlerFunc(r.getRepairSchedulesForCluster)))
	s.HandleApp("GET /repair_schedule", read(http.HandlerFunc(r.listSchedules)))
	s.HandleApp("DELETE /repair_schedule/{id}", write(http.HandlerFunc(r.deleteRepairSchedule)))
	s.HandleApp("GET /repair_schedule/{clusterName}/{id}/percent_repaired", read(http.HandlerFunc(r.getPercentRepairedMetricsForSchedule)))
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
		writeInternalError(w, r.exceptions, err)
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
		writeInternalError(w, r.exceptions, err) // checked by checkRequestForAddRepair; Java does not catch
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
			writeInternalError(w, r.exceptions, err)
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
		repairThreadCount = r.appCtx.Config.RepairThreadCount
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
		writeInternalError(w, r.exceptions, err)
		return
	}
	if found {
		writeLocation(w, http.StatusNoContent, repairScheduleURI(req, conflictingRepairSchedule.ID))
		return
	}

	existingSchedule, found, err := r.repairScheduleService.ConflictingRepairSchedule(ctx, cluster, unitBuilder)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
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
		writeInternalError(w, r.exceptions, err) // Java: runtime exceptions, not caught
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
		writeInternalError(w, r.exceptions, &service.IllegalStateError{Message: fmt.Sprintf("%t!=%t", unit.IncrementalRepair, incremental)})
		return
	}
	if percentUnrepairedThreshold > 0 && !incremental {
		writeInternalError(w, r.exceptions, &service.IllegalStateError{Message: "Setting a % repaired threshold can only be done on incremental schedules"})
		return
	}
	newRepairSchedule, err := r.repairScheduleService.StoreNewRepairSchedule(ctx, cluster, unit, days, next, owner,
		segments, parallel, intensity, force, adaptive, percentUnrepairedThreshold)
	if err != nil {
		writeInternalError(w, r.exceptions, err) // Java: no checked exception here; all are uncaught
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

// isSchedulePausing reports ACTIVE → PAUSED.
//
// Java: RepairScheduleResource.isPausing
func isSchedulePausing(oldState, newState core.ScheduleState) bool {
	return oldState == core.ScheduleStateActive && newState == core.ScheduleStatePaused
}

// isScheduleResuming reports PAUSED → ACTIVE.
//
// Java: RepairScheduleResource.isResuming
func isScheduleResuming(oldState, newState core.ScheduleState) bool {
	return oldState == core.ScheduleStatePaused && newState == core.ScheduleStateActive
}

// getSchedule reads a schedule; found is false when it is not stored. A storage error is
// answered with Dropwizard's 500 and gives ok false.
func (r *repairScheduleResource) getSchedule(w http.ResponseWriter, req *http.Request, id core.UUID) (s core.RepairSchedule, found, ok bool) {
	s, found, err := r.repairScheduleDao.GetRepairSchedule(req.Context(), id)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return core.RepairSchedule{}, false, false
	}
	return s, found, true
}

// modifyState pauses (ACTIVE → PAUSED) or resumes (PAUSED → ACTIVE) a schedule: 200 with its
// Location; 204 for the same state; 400 for any other transition.
//
// Java: RepairScheduleResource.modifyState
func (r *repairScheduleResource) modifyState(w http.ResponseWriter, req *http.Request) {
	repairScheduleID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	state, hasState := optString(req.URL.Query(), "state")
	r.logger.Info(fmt.Sprintf("modify repair schedule state called with: id = %s, state = %s", repairScheduleID, javaOptionalString(state, hasState)))
	if !hasState {
		writeJSONText(w, http.StatusBadRequest, `"state" argument missing`)
		return
	}
	repairSchedule, found, ok := r.getSchedule(w, req, repairScheduleID)
	if !ok {
		return
	}
	if !found {
		writeJSONText(w, http.StatusNotFound, "repair schedule with id "+repairScheduleID.String()+" not found")
		return
	}
	// Java reads the unit and does not use it; a missing unit is its uncaught exception.
	if _, err := r.appCtx.Storage.RepairUnitDao().GetRepairUnit(req.Context(), repairSchedule.RepairUnitID); err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	newState, err := core.ParseScheduleState(strings.ToUpper(state))
	if err != nil {
		r.logger.Error(err.Error(), "error", err)
		writeJSONText(w, http.StatusBadRequest, `invalid "state" argument: `+state)
		return
	}
	oldState := repairSchedule.State
	location := repairScheduleURI(req, repairSchedule.ID)
	if oldState == newState {
		writeLocation(w, http.StatusNoContent, location)
		return
	}
	var transition func(context.Context, core.RepairSchedule) (core.RepairSchedule, error)
	switch {
	case isSchedulePausing(oldState, newState):
		r.logger.Info(fmt.Sprintf("Pausing schedule %s", repairSchedule.ID))
		if r.schedulingManager != nil {
			transition = r.schedulingManager.PauseRepairSchedule
		}
	case isScheduleResuming(oldState, newState):
		r.logger.Info(fmt.Sprintf("Resuming schedule %s", repairSchedule.ID))
		if r.schedulingManager != nil {
			transition = r.schedulingManager.ResumeRepairSchedule
		}
	default:
		errMsg := fmt.Sprintf("Transition %s->%s not supported.", oldState, newState)
		r.logger.Error(errMsg)
		writeJSONText(w, http.StatusBadRequest, errMsg)
		return
	}
	if transition == nil {
		writeInternalError(w, r.exceptions, errors.New("api: no scheduling manager (Options.SchedulingManager)"))
		return
	}
	// Java ignores the returned schedule; its IllegalStateException is not caught.
	if _, err := transition(req.Context(), repairSchedule); err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	writeLocation(w, http.StatusOK, location)
}

// javaOptionalString is Optional.toString in a log message: Optional[v] or Optional.empty.
func javaOptionalString(v string, present bool) string {
	if !present {
		return "Optional.empty"
	}
	return "Optional[" + v + "]"
}

// repairScheduleStatus is the view of a schedule with its unit. A missing unit is Java's
// uncaught exception, returned as err.
//
// Java: RepairScheduleResource.getRepairScheduleStatus
func (r *repairScheduleResource) repairScheduleStatus(ctx context.Context, repairSchedule core.RepairSchedule) (view.RepairScheduleStatus, error) {
	repairUnit, err := r.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, repairSchedule.RepairUnitID)
	if err != nil {
		return view.RepairScheduleStatus{}, err
	}
	return view.NewRepairScheduleStatus(repairSchedule, repairUnit), nil
}

// writeScheduleStatuses answers 200 with the views of schedules ([] when none).
func (r *repairScheduleResource) writeScheduleStatuses(w http.ResponseWriter, req *http.Request, schedules []core.RepairSchedule, err error) {
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	statuses := make([]view.RepairScheduleStatus, 0, len(schedules))
	for _, s := range schedules {
		status, err := r.repairScheduleStatus(req.Context(), s)
		if err != nil {
			writeInternalError(w, r.exceptions, err)
			return
		}
		statuses = append(statuses, status)
	}
	_ = writeJSON(w, http.StatusOK, statuses)
}

// getRepairSchedule answers a schedule's status.
//
// Java: RepairScheduleResource.getRepairSchedule
func (r *repairScheduleResource) getRepairSchedule(w http.ResponseWriter, req *http.Request) {
	repairScheduleID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	r.logger.Debug(fmt.Sprintf("get repair_schedule called with: id = %s", repairScheduleID))
	r.answerSchedule(w, req, repairScheduleID, nil)
}

// answerSchedule answers 200 with the status of the stored schedule id, changed by change when
// not nil (and stored again), or Java's 404 text.
func (r *repairScheduleResource) answerSchedule(w http.ResponseWriter, req *http.Request, id core.UUID,
	change func(core.RepairSchedule) (core.RepairSchedule, error)) {
	repairSchedule, found, ok := r.getSchedule(w, req, id)
	if !ok {
		return
	}
	if !found {
		writeJSONText(w, http.StatusNotFound, "repair schedule with id "+id.String()+" doesn't exist")
		return
	}
	if change != nil {
		var err error
		if repairSchedule, err = change(repairSchedule); err != nil {
			writeInternalError(w, r.exceptions, err)
			return
		}
	}
	status, err := r.repairScheduleStatus(req.Context(), repairSchedule)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	_ = writeJSON(w, http.StatusOK, status)
}

// startRepairSchedule sets the schedule's next activation to now and answers its status.
//
// Java: RepairScheduleResource.startRepairSchedule
func (r *repairScheduleResource) startRepairSchedule(w http.ResponseWriter, req *http.Request) {
	repairScheduleID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	r.logger.Debug(fmt.Sprintf("start repair_schedule called with: id = %s", repairScheduleID))
	r.answerSchedule(w, req, repairScheduleID, func(s core.RepairSchedule) (core.RepairSchedule, error) { //nolint:contextcheck // the closure stores with req.Context()
		newSchedule, err := s.With().WithNextActivation(r.appCtx.Clock.Now()).Build(repairScheduleID)
		if err != nil {
			return core.RepairSchedule{}, err
		}
		// Java ignores whether the update stored anything.
		_, err = r.repairScheduleDao.UpdateRepairSchedule(req.Context(), newSchedule)
		return newSchedule, err
	})
}

// getRepairSchedulesForCluster answers the statuses of a cluster's schedules ([] for an
// unknown cluster).
//
// Java: RepairScheduleResource.getRepairSchedulesForCluster
func (r *repairScheduleResource) getRepairSchedulesForCluster(w http.ResponseWriter, req *http.Request) {
	clusterName := req.PathValue("cluster_name")
	r.logger.Debug(fmt.Sprintf("get repair schedules for cluster called with: cluster_name = %s", clusterName))
	schedules, err := r.repairScheduleDao.GetRepairSchedulesForCluster(req.Context(), clusterName)
	r.writeScheduleStatuses(w, req, schedules, err)
}

// listSchedules answers the statuses of the schedules of a cluster and/or keyspace, or of all.
//
// Java: RepairScheduleResource.listSchedules
func (r *repairScheduleResource) listSchedules(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	clusterName, hasCluster := optString(q, "clusterName")
	keyspaceName, hasKeyspace := optString(q, "keyspace")
	schedules, err := r.getScheduleList(req.Context(), clusterName, hasCluster, keyspaceName, hasKeyspace)
	r.writeScheduleStatuses(w, req, schedules, err)
}

// Java: RepairScheduleResource.getScheduleList
func (r *repairScheduleResource) getScheduleList(ctx context.Context, clusterName string, hasCluster bool, keyspaceName string, hasKeyspace bool) ([]core.RepairSchedule, error) {
	dao := r.repairScheduleDao
	switch {
	case hasCluster && hasKeyspace:
		return dao.GetRepairSchedulesForClusterAndKeyspace(ctx, clusterName, keyspaceName)
	case hasCluster:
		return dao.GetRepairSchedulesForCluster(ctx, clusterName)
	case hasKeyspace:
		return dao.GetRepairSchedulesForKeyspace(ctx, keyspaceName)
	default:
		return dao.GetAllRepairSchedules(ctx)
	}
}

// deleteRepairSchedule deletes a paused schedule of the given owner: 202 with no body.
//
// Java: RepairScheduleResource.deleteRepairSchedule
func (r *repairScheduleResource) deleteRepairSchedule(w http.ResponseWriter, req *http.Request) {
	repairScheduleID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	owner, hasOwner := optString(req.URL.Query(), "owner")
	r.logger.Info(fmt.Sprintf("delete repair schedule called with repairScheduleId: %s, and owner: %s", repairScheduleID, javaOptionalString(owner, hasOwner)))
	if !hasOwner {
		writeJSONText(w, http.StatusBadRequest, `required query parameter "owner" is missing`)
		return
	}
	scheduleToDelete, found, ok := r.getSchedule(w, req, repairScheduleID)
	if !ok {
		return
	}
	if !found {
		writeJSONText(w, http.StatusNotFound, `Repair schedule with id "`+repairScheduleID.String()+`" not found`)
		return
	}
	if scheduleToDelete.State == core.ScheduleStateActive {
		writeJSONText(w, http.StatusConflict, fmt.Sprintf("Repair schedule %s currently running. Must be first stopped", repairScheduleID))
		return
	}
	if !strings.EqualFold(scheduleToDelete.Owner, owner) {
		writeJSONText(w, http.StatusConflict, fmt.Sprintf("Repair schedule %s is not owned by %s", repairScheduleID, owner))
		return
	}
	if err := r.repairScheduleService.DeleteRepairSchedule(req.Context(), repairScheduleID); err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusAccepted)
}

// getPercentRepairedMetricsForSchedule answers the percent-repaired metrics of the last hour
// for a cluster's schedule ([] when none).
//
// Java: RepairScheduleResource.getPercentRepairedMetricsForSchedule
func (r *repairScheduleResource) getPercentRepairedMetricsForSchedule(w http.ResponseWriter, req *http.Request) {
	repairScheduleID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	since := r.appCtx.Clock.Now().Add(-time.Hour).UnixMilli()
	metrics := r.appCtx.Storage.GetPercentRepairedMetrics(req.PathValue("clusterName"), repairScheduleID, since)
	_ = writeJSON(w, http.StatusOK, view.NewPercentRepairedMetrics(metrics))
}

// consumesJSON is @Consumes(APPLICATION_JSON): a request whose media type is not
// application/json (in any case, parameters allowed) or has none is Jersey's 415; a Content-Type
// header that does not parse is Jetty's bare 400.
func consumesJSON(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		values, present := req.Header["Content-Type"]
		if !present {
			writeStatusError(w, http.StatusUnsupportedMediaType)
			return
		}
		mediaType, _, err := mime.ParseMediaType(values[0])
		if err != nil {
			writeEmptyError(w, http.StatusBadRequest)
			return
		}
		if mediaType != "application/json" {
			writeStatusError(w, http.StatusUnsupportedMediaType)
			return
		}
		next.ServeHTTP(w, req)
	})
}

// writeEmptyError answers a Response.status(…).build() without an entity, which Jetty sends with
// no body, no Content-Type and Cache-Control: must-revalidate,no-cache,no-store.
func writeEmptyError(w http.ResponseWriter, status int) {
	w.Header().Set("Cache-Control", "must-revalidate,no-cache,no-store")
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(status)
}

// applyRepairPatchParams applies the supplied (non-nil) values to a copy of repairSchedule; the
// owner is trimmed. A nil schedule gives nil.
//
// Deviation (decision 2026-12-16): Java sets adaptive to false and the threshold to -1 when the
// body omits them (the threshold getter answers -1 for null), so a PATCH of the owner alone
// turns off an incremental schedule's adaptive mode and threshold (patch-owner-only.txt). Go
// keeps the stored values; an explicit value is applied.
//
// Java: RepairScheduleResource.applyRepairPatchParams
func applyRepairPatchParams(repairSchedule *core.RepairSchedule, owner *string, repairParallelism *core.RepairParallelism,
	intensity *float64, scheduleDaysBetween, segmentCountPerNode *int, adaptive *bool, percentUnrepairedThreshold *int) (*core.RepairSchedule, error) {
	if repairSchedule == nil {
		return nil, nil
	}
	b := repairSchedule.With()
	if owner != nil {
		b = b.WithOwner(javaTrim(*owner))
	}
	if repairParallelism != nil {
		b = b.WithRepairParallelism(*repairParallelism)
	}
	if intensity != nil {
		b = b.WithIntensity(*intensity)
	}
	if scheduleDaysBetween != nil {
		b = b.WithDaysBetween(*scheduleDaysBetween)
	}
	if segmentCountPerNode != nil {
		b = b.WithSegmentCountPerNode(*segmentCountPerNode)
	}
	if percentUnrepairedThreshold != nil {
		b = b.WithPercentUnrepairedThreshold(*percentUnrepairedThreshold)
	}
	if adaptive != nil {
		b = b.WithAdaptive(*adaptive)
	}
	patched, err := b.Build(repairSchedule.ID)
	if err != nil {
		return nil, err
	}
	return &patched, nil
}

// patchRepairSchedule changes the editable values of a schedule and answers its status.
// consumesJSON has checked the Content-Type. Then, as Jersey and Dropwizard do before the
// method runs: the id (404), the body (400 "Unable to process JSON"), @NotNull (422) and @Valid
// (422).
//
// Java: RepairScheduleResource.patchRepairSchedule
func (r *repairScheduleResource) patchRepairSchedule(w http.ResponseWriter, req *http.Request) {
	repairScheduleID, ok := pathUUID(w, req, "id")
	if !ok {
		return
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Unable to process JSON")
		return
	}
	editable, isNull, err := decodeEditableRepairSchedule(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Unable to process JSON")
		return
	}
	if isNull {
		writeValidationErrors(w, []string{"The request body must not be null"})
		return
	}
	if msgs := validateEditableRepairSchedule(editable); len(msgs) > 0 {
		writeValidationErrors(w, msgs)
		return
	}
	// Java's null-id and null-body 400s cannot happen past Jersey's checks.

	repairSchedule, found, ok := r.getSchedule(w, req, repairScheduleID)
	if !ok {
		return
	}
	if !found {
		writeEmptyError(w, http.StatusNotFound)
		return
	}
	patchedRepairSchedule, err := applyRepairPatchParams(&repairSchedule, editable.Owner, editable.RepairParallelism,
		editable.Intensity, editable.DaysBetween, editable.SegmentCountPerNode, editable.Adaptive, editable.PercentUnrepairedThreshold)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	updated, err := r.repairScheduleDao.UpdateRepairSchedule(req.Context(), *patchedRepairSchedule)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	if !updated {
		writeEmptyError(w, http.StatusInternalServerError)
		return
	}
	status, err := r.repairScheduleStatus(req.Context(), *patchedRepairSchedule)
	if err != nil {
		writeInternalError(w, r.exceptions, err)
		return
	}
	_ = writeJSON(w, http.StatusOK, status)
}
