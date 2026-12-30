package api

// Java member                              | Go member                          | Notes
// ClusterResource                          | clusterResource                    | One per server, built by registerResources.
// context, clusterFacade                   | appCtx, appCtx.ClusterFacade       |
// clusterRepairScheduler                   | clusterRepairScheduler             |
// repairScheduleService, repairRunDao      | repairScheduleService, appCtx.Storage.RepairRunDao() |
// cryptograph                              | (dropped)                          | Only encrypted JMX passwords; Go has no encryption, see addOrUpdateCluster.
// eventsDao                                | (dropped)                          | Diagnostic events are a dropped feature.
// parseSeedHosts                           | parseSeedHosts                     | The set comes out sorted.
// parseSeedHost                            | parseSeedHost                      |
// parseClusterNameFromSeedHost             | parseClusterNameFromSeedHost       | Java's IndexOutOfBoundsException → error.
// getClusterList                           | getClusterList                     |
// getCluster                               | getCluster                         | JMX credentials: always "" and false (no JMX).
// getClusterTables                         | getClusterTables                   |
// deleteCluster                            | deleteCluster                      | Event subscription check dropped; running-run check fixed (see there).
// addOrUpdateCluster (4 endpoints)         | postCluster, postClusterAuth, putCluster, putClusterAuth, then addOrUpdateCluster |
// findClusterWithSeedHost                  | findClusterWithSeedHost            | jmxPort and JMX credentials dropped (no JMX).
// updateClusterSeeds                       | updateClusterSeeds                 |

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// clusterResourceLogger is the Java logger of ClusterResource.
const clusterResourceLogger = "io.cassandrareaper.resources.ClusterResource"

// clusterResource serves /cluster.
//
// Java: ClusterResource
type clusterResource struct {
	appCtx                 *service.AppContext
	clusterRepairScheduler *service.ClusterRepairScheduler
	repairScheduleService  *service.RepairScheduleService
	logger                 *slog.Logger // ClusterResource
	exceptions             *slog.Logger // LoggingExceptionMapper
}

// registerClusterResource registers the routes of ClusterResource with their @RolesAllowed.
func registerClusterResource(s *Server, c *clusterResource) {
	read := s.Auth().RolesAllowed("user", "operator")
	write := s.Auth().RolesAllowed("operator")
	s.HandleApp("GET /cluster", read(http.HandlerFunc(c.getClusterList)))
	s.HandleApp("GET /cluster/{cluster_name}", read(http.HandlerFunc(c.getCluster)))
	s.HandleApp("GET /cluster/{cluster_name}/tables", read(http.HandlerFunc(c.getClusterTables)))
	s.HandleApp("POST /cluster", write(http.HandlerFunc(c.postCluster)))
	s.HandleApp("POST /cluster/auth", write(http.HandlerFunc(c.postClusterAuth)))
	s.HandleApp("PUT /cluster/{cluster_name}", write(http.HandlerFunc(c.putCluster)))
	s.HandleApp("PUT /cluster/auth/{cluster_name}", write(http.HandlerFunc(c.putClusterAuth)))
	s.HandleApp("DELETE /cluster/{cluster_name}", write(http.HandlerFunc(c.deleteCluster)))
}

// parseSeedHosts splits a comma-separated seed host list, trims each host and drops its
// "@cluster" suffix. The result is a set: sorted, without duplicates.
//
// Java: ClusterResource.parseSeedHosts
func parseSeedHosts(seedHost string) []string {
	var hosts []string
	for _, h := range javaSplitComma(seedHost) {
		hosts = append(hosts, parseSeedHost(strings.TrimSpace(h)))
	}
	slices.Sort(hosts)
	return slices.Compact(hosts)
}

// javaSplitComma is Java's s.split(","): trailing empty strings are dropped, except that an
// empty s gives [""].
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

// parseSeedHost drops the "@cluster" suffix of a seed host.
//
// Java: ClusterResource.parseSeedHost
func parseSeedHost(seedHost string) string {
	host, _, _ := strings.Cut(seedHost, "@")
	return host
}

// parseClusterNameFromSeedHost returns the cluster name of "host@name[,…]": the text between the
// first host's first and second @. ok is false without any @. When the first host has no @
// (only a later one does), Java's Iterables.get throws IndexOutOfBoundsException; that is err.
//
// Java: ClusterResource.parseClusterNameFromSeedHost
func parseClusterNameFromSeedHost(seedHost string) (name string, ok bool, err error) {
	if !strings.Contains(seedHost, "@") {
		return "", false, nil
	}
	hosts := javaSplitComma(seedHost)
	if len(hosts) == 0 {
		return "", false, nil
	}
	parts := strings.Split(strings.TrimSpace(hosts[0]), "@")
	if len(parts) < 2 {
		return "", false, fmt.Errorf("no cluster name in the first seed host of %q", seedHost)
	}
	return parts[1], true, nil
}

// getClusterList answers the names of the stored clusters, ordered by state then name; with
// seedHost, only the clusters whose seed hosts contain it exactly.
//
// Java: ClusterResource.getClusterList
func (c *clusterResource) getClusterList(w http.ResponseWriter, r *http.Request) {
	c.logger.Debug("get cluster list called")
	seedHost, hasSeedHost := optString(r.URL.Query(), "seedHost")
	clusters, err := c.appCtx.Storage.ClusterDao().GetClusters(r.Context())
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	clusters = slices.DeleteFunc(clusters, func(cl core.Cluster) bool {
		return hasSeedHost && !slices.Contains(cl.SeedHosts, seedHost)
	})
	slices.SortStableFunc(clusters, core.Cluster.Compare)
	names := make([]string, 0, len(clusters))
	for _, cl := range clusters {
		names = append(names, cl.Name)
	}
	_ = writeJSON(w, http.StatusOK, names)
}

// getCluster answers the ClusterStatus of a stored cluster: its latest runs (at most limit),
// its schedules and the nodes' status.
//
// Java: ClusterResource.getCluster
func (c *clusterResource) getCluster(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	clusterName := r.PathValue("cluster_name")
	limit, hasLimit, ok := optInt(r.URL.Query(), "limit")
	if !ok {
		writeStatusError(w, http.StatusNotFound) // Jersey: a @QueryParam that fails conversion
		return
	}
	if !hasLimit {
		limit = math.MaxInt32
	}
	c.logger.Debug(fmt.Sprintf("get cluster called with cluster_name: %s", clusterName))

	cluster, err := c.appCtx.Storage.ClusterDao().GetCluster(ctx, clusterName)
	if errors.Is(err, storage.ErrNotFound) {
		writeText(w, http.StatusNotFound, "application/json", `Cluster with name "`+clusterName+`" not found`)
		return
	}
	if err != nil {
		writeInternalError(w, c.exceptions, err) // Java: a storage RuntimeException, not caught
		return
	}

	runRows, err := c.appCtx.Storage.RepairRunDao().GetClusterRunStatuses(ctx, cluster.Name, limit)
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	now := c.appCtx.Clock.Now()
	runs := make([]view.RepairRunStatus, 0, len(runRows))
	for _, row := range runRows {
		row.Run.SegmentCount = row.TotalSegments // Java: MemoryRepairRunDao.getClusterRunStatuses
		runs = append(runs, view.NewRepairRunStatus(row.Run, row.Unit, row.SegmentsRepaired, now))
	}
	scheduleRows, err := c.appCtx.Storage.RepairScheduleDao().GetClusterScheduleStatuses(ctx, cluster.Name)
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	schedules := make([]view.RepairScheduleStatus, 0, len(scheduleRows))
	for _, row := range scheduleRows {
		schedules = append(schedules, view.NewRepairScheduleStatus(row.Schedule, row.Unit))
	}
	nodes, err := c.appCtx.ClusterFacade.GetNodesStatus(ctx, cluster)
	if err != nil {
		// Deviation: Java answers a ReaperException with 500 and the exception itself as the
		// entity, a Jackson dump of the Throwable (stack trace included) that no client reads.
		// Go answers 500 with the error message as text.
		c.logger.Error(fmt.Sprintf("Failed getting cluster %s info", clusterName), "error", err)
		writeText(w, http.StatusInternalServerError, "application/json", err.Error())
		return
	}

	// Java reads JMX credentials only with a JMX connection factory; with the HTTP management
	// connection they are always "" and false.
	_ = writeJSON(w, http.StatusOK, view.NewClusterStatus(cluster, "", false, runs, schedules, nodes))
}

// getClusterTables answers the cluster's tables by keyspace. An unknown cluster or a node error
// is an exception Java does not catch: Dropwizard's 500.
//
// Java: ClusterResource.getClusterTables
func (c *clusterResource) getClusterTables(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	cluster, err := c.appCtx.Storage.ClusterDao().GetCluster(ctx, r.PathValue("cluster_name"))
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	tables, err := c.appCtx.ClusterFacade.ListTablesByKeyspace(ctx, cluster)
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	if tables == nil {
		tables = map[string][]string{}
	}
	_ = writeJSON(w, http.StatusOK, tables)
}

// postCluster is POST /cluster?seedHost=…&jmxPort=…
//
// Java: ClusterResource.addOrUpdateCluster(UriInfo, Optional<String>, Optional<Integer>)
func (c *clusterResource) postCluster(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	seedHost, hasSeedHost := optString(q, "seedHost")
	if _, _, ok := optInt(q, "jmxPort"); !ok {
		writeStatusError(w, http.StatusNotFound) // Jersey: a @QueryParam that fails conversion
		return
	}
	c.logger.Info(fmt.Sprintf("POST addOrUpdateCluster called with seedHost: %s", javaOptional(seedHost, hasSeedHost)))
	c.addOrUpdateCluster(w, r, "", false, seedHost, hasSeedHost, "", "")
}

// postClusterAuth is POST /cluster/auth with the form seedHost, jmxPort, jmxUsername and
// jmxPassword.
//
// Java: ClusterResource.addOrUpdateCluster(UriInfo, @FormParam …)
func (c *clusterResource) postClusterAuth(w http.ResponseWriter, r *http.Request) {
	form, ok := formValues(w, r)
	if !ok {
		return
	}
	seedHost, hasSeedHost, jmxUsername, jmxPassword, ok := clusterForm(w, form)
	if !ok {
		return
	}
	c.logger.Info(fmt.Sprintf("POST addOrUpdateCluster called with seedHost: %s", javaOptional(seedHost, hasSeedHost)))
	c.addOrUpdateCluster(w, r, "", false, seedHost, hasSeedHost, jmxUsername, jmxPassword)
}

// putCluster is PUT /cluster/{cluster_name}?seedHost=…&jmxPort=…
//
// Java: ClusterResource.addOrUpdateCluster(UriInfo, String, Optional<String>, Optional<Integer>)
func (c *clusterResource) putCluster(w http.ResponseWriter, r *http.Request) {
	clusterName := r.PathValue("cluster_name")
	q := r.URL.Query()
	seedHost, hasSeedHost := optString(q, "seedHost")
	if _, _, ok := optInt(q, "jmxPort"); !ok {
		writeStatusError(w, http.StatusNotFound)
		return
	}
	c.logger.Info(fmt.Sprintf("PUT addOrUpdateCluster called with: cluster_name = %s, seedHost = %s",
		clusterName, javaOptional(seedHost, hasSeedHost)))
	c.addOrUpdateCluster(w, r, clusterName, true, seedHost, hasSeedHost, "", "")
}

// putClusterAuth is PUT /cluster/auth/{cluster_name} with the form of postClusterAuth.
//
// Java: ClusterResource.addOrUpdateCluster(UriInfo, String, @FormParam …)
func (c *clusterResource) putClusterAuth(w http.ResponseWriter, r *http.Request) {
	clusterName := r.PathValue("cluster_name")
	form, ok := formValues(w, r)
	if !ok {
		return
	}
	seedHost, hasSeedHost, jmxUsername, jmxPassword, ok := clusterForm(w, form)
	if !ok {
		return
	}
	c.logger.Info(fmt.Sprintf("PUT addOrUpdateCluster called with: cluster_name = %s, seedHost = %s",
		clusterName, javaOptional(seedHost, hasSeedHost)))
	c.addOrUpdateCluster(w, r, clusterName, true, seedHost, hasSeedHost, jmxUsername, jmxPassword)
}

// clusterForm reads the form parameters of the /cluster/auth endpoints. A jmxPort that does not
// parse is Jersey's 400 for a @FormParam.
func clusterForm(w http.ResponseWriter, form url.Values) (seedHost string, hasSeedHost bool, jmxUsername, jmxPassword string, ok bool) {
	if _, _, ok := optInt(form, "jmxPort"); !ok {
		writeStatusError(w, http.StatusBadRequest)
		return "", false, "", "", false
	}
	seedHost, hasSeedHost = optString(form, "seedHost")
	jmxUsername, _ = optString(form, "jmxUsername")
	jmxPassword, _ = optString(form, "jmxPassword")
	return seedHost, hasSeedHost, jmxUsername, jmxPassword, true
}

// javaOptional renders Optional.orElse(null) in a log message.
func javaOptional(v string, present bool) string {
	if !present {
		return "null"
	}
	return v
}

// addOrUpdateCluster registers the cluster the seed host belongs to, or refreshes the seeds of
// a cluster already registered. clusterName is the PUT path name (hasClusterName false for
// POST).
//
// Java: ClusterResource.addOrUpdateCluster (private)
func (c *clusterResource) addOrUpdateCluster(w http.ResponseWriter, r *http.Request,
	clusterName string, hasClusterName bool, seedHost string, hasSeedHost bool, jmxUsername, jmxPassword string,
) {
	ctx := r.Context()
	if !hasSeedHost {
		c.logger.Error(fmt.Sprintf("POST/PUT on cluster resource %s called without seedHost", javaOptional(clusterName, hasClusterName)))
		writeText(w, http.StatusBadRequest, "application/json", `query parameter "seedHost" required`)
		return
	}

	// Java encrypts the credentials with the configured Cryptograph and refuses them when the
	// "encrypted" password equals the plain one, which is the NoopCryptograph used without an
	// encryption configuration. Go has no encryption, so this is always that path. Otherwise
	// JMX credentials are not ported and are ignored.
	if strings.TrimSpace(jmxUsername) != "" && strings.TrimSpace(jmxPassword) != "" {
		writeText(w, http.StatusBadRequest, "application/json",
			"Unable to store JMX Credentials without first enabling encryption in the reaper configuration")
		return
	}

	cluster, found, err := c.findClusterWithSeedHost(ctx, seedHost)
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	if !found {
		writeText(w, http.StatusBadRequest, "application/json",
			fmt.Sprintf("no cluster %s with seed host %s", clusterName, seedHost))
		return
	}
	if hasClusterName && cluster.Name != clusterName {
		msg := fmt.Sprintf("POST/PUT on cluster resource %s called with seedHost %s belonging to different cluster %s",
			clusterName, seedHost, cluster.Name)
		c.logger.Info(msg)
		writeText(w, http.StatusBadRequest, "application/json", msg)
		return
	}

	clusters, err := c.appCtx.Storage.ClusterDao().GetClusters(ctx)
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	existing, isExisting := core.Cluster{}, false
	for _, cl := range clusters {
		if strings.EqualFold(cl.Name, cluster.Name) {
			existing, isExisting = cl, true
			break
		}
	}

	location := requestBaseURI(r) + "/cluster/" + url.PathEscape(cluster.Name)
	if isExisting {
		c.logger.Debug(fmt.Sprintf("Attempting updating nodelist for cluster %s", existing.Name))
		// the cluster is already managed by reaper. if nothing is changed return 204. then if
		// updated return 200.
		if c.appCtx.Config.EnableDynamicSeedList {
			updated, err := c.updateClusterSeeds(ctx, existing, seedHost)
			var reaperErr *seedUpdateError
			switch {
			case errors.As(err, &reaperErr):
				c.logger.Error("fail:", "error", err)
				writeText(w, http.StatusInternalServerError, "application/json", reaperErr.msg)
				return
			case err != nil: // Java: an uncaught exception
				writeInternalError(w, c.exceptions, err)
				return
			}
			if slices.Equal(updated.SeedHosts, existing.SeedHosts) {
				c.logger.Debug(fmt.Sprintf("Nodelist of cluster %s is already up to date.", existing.Name))
				writeLocation(w, http.StatusNoContent, location)
				return
			}
			c.logger.Info(fmt.Sprintf("Nodelist of cluster %s updated", existing.Name))
			writeLocation(w, http.StatusOK, location)
			return
		}
		writeLocation(w, http.StatusNoContent, location)
		return
	}

	c.logger.Info(fmt.Sprintf("creating new cluster based on given seed host: %s", cluster.Name))
	if _, err := c.appCtx.Storage.ClusterDao().AddCluster(ctx, cluster); err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	if c.appCtx.Config.AutoScheduling.Enabled {
		if err := c.clusterRepairScheduler.ScheduleRepairs(ctx, cluster); err != nil {
			msg := fmt.Sprintf("failed to automatically schedule repairs for cluster %s with seed host %s", clusterName, seedHost)
			c.logger.Error(msg, "error", err)
			writeText(w, http.StatusInternalServerError, "application/json", msg)
			return
		}
	}
	writeLocation(w, http.StatusCreated, location)
}

// requestBaseURI is Jersey's base URI of the request: scheme and Host, the app being served at /.
func requestBaseURI(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

// writeLocation answers status with a Location header and no body, as Response.created,
// Response.ok().location() and Response.noContent().location() without an entity.
func writeLocation(w http.ResponseWriter, status int, location string) {
	w.Header().Set("Location", location)
	if status != http.StatusNoContent {
		w.Header().Set("Content-Length", "0")
	}
	w.WriteHeader(status)
}

// FindClusterWithSeedHost is findClusterWithSeedHost for the start in SIDECAR, where Java calls the
// resource's method.
func FindClusterWithSeedHost(ctx context.Context, app *service.AppContext, root *slog.Logger, seedHost string) (cluster core.Cluster, found bool, err error) {
	c := &clusterResource{appCtx: app, logger: logging.Named(root, clusterResourceLogger)}
	return c.findClusterWithSeedHost(ctx, seedHost)
}

// findClusterWithSeedHost asks the node(s) of seedHost for their cluster name, partitioner and
// live nodes, and returns the cluster they describe: ACTIVE, contacted today, seeded with the
// parsed seed hosts or, with enableDynamicSeedList, the live nodes. found is false when a node
// call fails (logged, as Java's ReaperException). err is what Java does not catch.
//
// Java: ClusterResource.findClusterWithSeedHost
func (c *clusterResource) findClusterWithSeedHost(ctx context.Context, seedHost string) (cluster core.Cluster, found bool, err error) {
	seedHosts := parseSeedHosts(seedHost)
	name, _, err := parseClusterNameFromSeedHost(seedHost)
	if err != nil {
		return core.Cluster{}, false, err
	}
	probe, err := core.NewClusterBuilder().WithName(name).WithSeedHosts([]string{seedHost}).Build()
	if err != nil {
		return core.Cluster{}, false, err
	}
	facade := c.appCtx.ClusterFacade
	failed := func(err error) (core.Cluster, bool, error) {
		c.logger.Error(fmt.Sprintf("failed to find cluster with seed hosts: [%s]", strings.Join(seedHosts, ", ")), "error", err)
		return core.Cluster{}, false, nil
	}
	clusterName, err := facade.GetClusterName(ctx, probe, seedHosts)
	if err != nil {
		return failed(err)
	}
	partitioner, err := facade.GetPartitioner(ctx, probe, seedHosts)
	if err != nil {
		return failed(err)
	}
	liveNodes, err := facade.GetLiveNodesEndpoints(ctx, probe, seedHosts)
	if err != nil {
		return failed(err)
	}
	if c.appCtx.Config.EnableDynamicSeedList && len(liveNodes) > 0 {
		seedHosts = liveNodes
	}
	c.logger.Debug(fmt.Sprintf("Cluster [%s]", strings.Join(seedHosts, ", ")))

	cluster, err = core.NewClusterBuilder().
		WithName(clusterName).
		WithPartitioner(partitioner).
		WithSeedHosts(seedHosts).
		WithState(core.ClusterStateActive).
		WithLastContact(c.appCtx.Clock.Now()).
		Build()
	if err != nil {
		return core.Cluster{}, false, err
	}
	return cluster, true, nil
}

// seedUpdateError is the ReaperException updateClusterSeeds throws; addOrUpdateCluster answers
// it with 500 and its message as text.
type seedUpdateError struct {
	msg   string
	cause error
}

func (e *seedUpdateError) Error() string { return e.msg + ": " + e.cause.Error() }
func (e *seedUpdateError) Unwrap() error { return e.cause }

// updateClusterSeeds replaces the cluster's seeds with the live nodes seen from seedHosts when
// they differ, and returns the cluster as stored. A node error is a *seedUpdateError. When the
// cluster's current live nodes and the new ones share no node, it returns Java's uncaught
// IllegalArgumentException as a plain error.
//
// Java: ClusterResource.updateClusterSeeds
func (c *clusterResource) updateClusterSeeds(ctx context.Context, cluster core.Cluster, seedHosts string) (core.Cluster, error) {
	newSeeds := parseSeedHosts(seedHosts)
	wrap := func(err error) error {
		return &seedUpdateError{
			msg:   fmt.Sprintf("failed to update cluster %s from new seed hosts %s", cluster.Name, seedHosts),
			cause: err,
		}
	}
	previous, err := c.appCtx.ClusterFacade.GetLiveNodes(ctx, cluster)
	if err != nil {
		return core.Cluster{}, wrap(err)
	}
	live, err := c.appCtx.ClusterFacade.GetLiveNodesEndpoints(ctx, cluster, newSeeds)
	if err != nil {
		return core.Cluster{}, wrap(err)
	}
	previousNodes, liveNodes := sortedSet(previous), sortedSet(live)

	if !slices.ContainsFunc(previousNodes, func(n string) bool { return slices.Contains(liveNodes, n) }) {
		//lint:ignore ST1005 the text is Java's checkArgument message
		return core.Cluster{}, fmt.Errorf("Trying to update a different cluster using the same name: %s. No nodes overlap between %s and %s",
			cluster.Name, strings.Join(previousNodes, ","), strings.Join(liveNodes, ","))
	}

	if !slices.Equal(cluster.SeedHosts, liveNodes) {
		updated, err := cluster.With().
			WithSeedHosts(liveNodes).
			WithState(core.ClusterStateActive).
			WithLastContact(c.appCtx.Clock.Now()).
			Build()
		if err != nil {
			return core.Cluster{}, err
		}
		if _, err := c.appCtx.Storage.ClusterDao().UpdateCluster(ctx, updated); err != nil {
			return core.Cluster{}, err // Java: a storage RuntimeException, not caught
		}
		cluster = updated
	}
	return cluster, nil
}

// sortedSet is ImmutableSet.copyOf as a sorted, deduplicated copy.
func sortedSet(s []string) []string {
	out := slices.Clone(s)
	slices.Sort(out)
	return slices.Compact(out)
}

// deleteCluster deletes a cluster with its schedules, runs and repair units. Without force it
// refuses while the cluster has schedules or runs; it always refuses while one of its runs is
// RUNNING. An unknown cluster is deleted without error (202).
//
// Java: ClusterResource.deleteCluster
func (c *clusterResource) deleteCluster(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	clusterName := r.PathValue("cluster_name")
	force, _ := optBool(r.URL.Query(), "force")
	c.logger.Info(fmt.Sprintf("delete cluster %s", clusterName))

	conflict := func(reason string) {
		writeText(w, http.StatusConflict, "application/json", `cluster "`+clusterName+`" cannot be deleted, as it has `+reason)
	}
	repairSchedulesForCluster, err := c.appCtx.Storage.RepairScheduleDao().GetRepairSchedulesForCluster(ctx, clusterName)
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	runDao := c.appCtx.Storage.RepairRunDao()
	if !force {
		if len(repairSchedulesForCluster) > 0 {
			conflict("repair schedules")
			return
		}
		runs, err := runDao.GetRepairRunsForCluster(ctx, clusterName, 0) // Java: Optional.empty()
		if err != nil {
			writeInternalError(w, c.exceptions, err)
			return
		}
		if len(runs) > 0 {
			conflict("repair runs")
			return
		}
		// dropped: Java's third check, "as it has diagnostic events subscriptions", goes with
		// the diagnostic events feature (the DAO still deletes leftover subscription rows).
	}

	// Deviation (decision 2026-12-16): Java compares the literal string "clusterName" with each
	// running run's cluster name, so the check never fires. Go compares the run's cluster name
	// with the cluster's symbolic name, and refuses even with force.
	running, err := runDao.GetRepairRunsWithState(ctx, core.RunStateRunning)
	if err != nil {
		writeInternalError(w, c.exceptions, err)
		return
	}
	symbolicName := core.ToSymbolicName(clusterName)
	if slices.ContainsFunc(running, func(run core.RepairRun) bool { return run.ClusterName == symbolicName }) {
		conflict("running repairs. Stop them first.")
		return
	}

	// delete existing repair schedules to properly unregister metrics associated with the
	// schedules
	for _, schedule := range repairSchedulesForCluster {
		if err := c.repairScheduleService.DeleteRepairSchedule(ctx, schedule.ID); err != nil {
			writeInternalError(w, c.exceptions, err)
			return
		}
	}
	if _, err := c.appCtx.Storage.ClusterDao().DeleteCluster(ctx, clusterName); err != nil && !errors.Is(err, storage.ErrNotFound) {
		writeInternalError(w, c.exceptions, err)
		return
	}
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusAccepted)
}
