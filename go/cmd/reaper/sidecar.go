package main

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// findLocalNode asks the node next to this SIDECAR instance for its address and its cluster. The
// node must answer, although enforcedLocalNode wins over the address it gives: so it does in Java.
//
// Java: the first part of ReaperApplication.maybeInitializeSidecarMode, and MetricsService.<init>
// for the cluster
func (a *app) findLocalNode(ctx context.Context, factory management.ConnectionFactory) (core.Node, error) {
	host := core.Node{Hostname: cmp.Or(a.cfg.EnforcedLocalNode, management.Localhost)}
	proxy, err := factory.ConnectAny(ctx, []core.Node{host})
	var address string
	if err == nil {
		address, err = proxy.GetLocalEndpoint(ctx)
	}
	if err != nil {
		a.logger.Error("Failed connecting to the local node in sidecar mode "+host.Hostname, "error", err)
		return core.Node{}, fmt.Errorf("connecting to the local node %s in sidecar mode: %w", host.Hostname, err)
	}
	node := core.Node{Hostname: cmp.Or(a.cfg.EnforcedLocalNode, address), ClusterName: core.ToSymbolicName(proxy.GetClusterName(ctx))}
	a.logger.Info("Sidecar mode. Local node is : " + node.Hostname)
	return node, nil
}

// registerSidecarCluster stores the cluster of the local node unless it is known. Several sidecars
// of a cluster may do so at once. A cluster that cannot be described is logged and not registered.
//
// Java: ReaperApplication.selfRegisterClusterForSidecar
func (a *app) registerSidecarCluster(ctx context.Context) error {
	cluster, found, err := api.FindClusterWithSeedHost(ctx, a.appCtx, a.root, cmp.Or(a.cfg.EnforcedLocalNode, management.Localhost))
	if err != nil || !found {
		return err
	}
	clusters, err := a.store.ClusterDao().GetClusters(ctx)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(clusters, func(c core.Cluster) bool { return c.Name == cluster.Name }) {
		return nil
	}
	a.logger.Info("registering new cluster : " + cluster.Name)
	_, err = a.store.ClusterDao().AddCluster(ctx, cluster)
	return err
}

func isSidecar(cfg *config.Config) bool {
	return cfg.DatacenterAvailability == config.DatacenterAvailabilitySidecar
}
