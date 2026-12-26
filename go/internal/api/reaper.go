package api

// Java member                              | Go member                      | Notes
// ReaperResource.getDatacenterAvailability | datacenterAvailabilityHandler  |
// NodeStatsResource.listTokens             | listTokensHandler              | The other NodeStatsResource routes are dropped (RGO-35's router).

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// nodeStatsResourceLogger is the Java logger of NodeStatsResource, whose listTokens this file
// ports. ReaperResource itself logs nothing (its LOG is SnapshotResource's, unused).
const nodeStatsResourceLogger = "io.cassandrareaper.resources.NodeStatsResource"

// registerReaperResource registers ReaperResource and NodeStatsResource.listTokens with their
// @RolesAllowed.
func registerReaperResource(s *Server, app *service.AppContext) {
	read := s.Auth().RolesAllowed("user", "operator")
	s.HandleApp("GET /reaper/datacenterAvailability", read(datacenterAvailabilityHandler(app)))
	s.HandleApp("GET /node/tokens/{clusterName}/{host}", read(listTokensHandler(logging.Named(s.root, nodeStatsResourceLogger), app)))
}

// datacenterAvailabilityHandler answers {"datacenterAvailability":"<ALL|LOCAL|EACH|SIDECAR>"}.
//
// Java: ReaperResource.getDatacenterAvailability
func datacenterAvailabilityHandler(app *service.AppContext) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = writeJSON(w, http.StatusOK, map[string]string{
			"datacenterAvailability": string(app.Config.DatacenterAvailability),
		})
	})
}

// javaNullClusterMessage is the message of the NullPointerException Java's listTokens catches
// when the cluster is unknown (getCluster returned null); clients see it as the 500 body.
const javaNullClusterMessage = `Cannot invoke "io.cassandrareaper.core.Cluster.getSeedHosts()" because "cluster" is null`

// listTokensHandler answers the tokens a node owns.
//
// Deviation (decided by the user, 2026-12-16): the tokens come in the facade's numeric
// ascending order; Java writes a HashMap's grouping order. The contract suite compares the
// lists as sets.
//
// Java: NodeStatsResource.listTokens
func listTokensHandler(logger *slog.Logger, app *service.AppContext) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		fail := func(msg string, err error) {
			logger.Error(msg, "error", err)
			writeText(w, http.StatusInternalServerError, "application/json", msg)
		}
		// Java's checkState(clusterName non-empty) cannot fail: the route needs a non-empty
		// segment.
		cluster, err := app.Storage.ClusterDao().GetCluster(ctx, r.PathValue("clusterName"))
		if errors.Is(err, storage.ErrNotFound) {
			fail(javaNullClusterMessage, err)
			return
		}
		if err != nil {
			fail(err.Error(), err)
			return
		}
		tokens, err := app.ClusterFacade.GetTokensByNode(ctx, cluster)
		if err != nil {
			fail(err.Error(), err)
			return
		}
		hostTokens, ok := tokens[r.PathValue("host")]
		if !ok {
			// Java's Response.ok().entity(null): 200, no body, no Content-Type.
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)
			return
		}
		if hostTokens == nil {
			hostTokens = []string{}
		}
		_ = writeJSON(w, http.StatusOK, hostTokens)
	})
}
