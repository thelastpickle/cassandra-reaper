package api

// Java member                              | Go member                          | Notes
// ClusterResource                          | clusterResource                    | One per server, built by registerResources.
// context, clusterFacade                   | appCtx, appCtx.ClusterFacade       |
// clusterRepairScheduler                   | clusterRepairScheduler             |
// repairScheduleService, repairRunDao      | repairScheduleService, appCtx.Storage.RepairRunDao() |
// cryptograph                              | (dropped)                          | Only encrypted JMX passwords; Go has no encryption, see addOrUpdateCluster.
// eventsDao                                | (dropped)                          | Diagnostic events are a dropped feature.
// getClusterList                           | getClusterList                     |

import (
	"log/slog"
	"net/http"
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
)

// clusterResource serves /cluster.
//
// Java: ClusterResource
type clusterResource struct {
	appCtx                 *service.AppContext
	clusterRepairScheduler *service.ClusterRepairScheduler
	repairScheduleService  *service.RepairScheduleService
	logger                 *slog.Logger
}

// registerClusterResource registers the routes of ClusterResource with their @RolesAllowed.
func registerClusterResource(s *Server, c *clusterResource) {
	read := s.Auth().RolesAllowed("user", "operator")
	s.HandleApp("GET /cluster", read(http.HandlerFunc(c.getClusterList)))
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
		writeInternalError(w, c.logger, err)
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
