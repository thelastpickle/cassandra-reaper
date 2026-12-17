//go:build e2e

package e2e

import (
	"net/http"
	"testing"
)

// Scenarios run in file order (Go runs top-level tests in source order, files by name):
// scenarios_env_test.go, scenarios_repair_test.go, then scenarios_schedule_test.go.

// Test01_environment: Reaper is up, the cluster is registered through cassandra-1 and Reaper
// sees the three nodes up and NORMAL.
func Test01_environment(t *testing.T) {
	scenario(t)
	var cl struct {
		Name        string   `json:"name"`
		SeedHosts   []string `json:"seed_hosts"`
		NodesStatus struct {
			EndpointStates []struct {
				Endpoints map[string]map[string][]struct {
					Endpoint string `json:"endpoint"`
					Status   string `json:"status"`
				} `json:"endpoints"`
			} `json:"endpointStates"`
		} `json:"nodes_status"`
	}
	call(t, http.MethodGet, "/cluster/"+clusterName, nil, &cl)
	if cl.Name != clusterName {
		t.Errorf("cluster name = %q, want %q", cl.Name, clusterName)
	}
	if len(cl.NodesStatus.EndpointStates) == 0 {
		t.Fatal("no endpoint states")
	}
	statuses := map[string]string{}
	for _, dc := range cl.NodesStatus.EndpointStates[0].Endpoints {
		for _, rack := range dc {
			for _, e := range rack {
				statuses[e.Endpoint] = e.Status
			}
		}
	}
	if len(statuses) != len(nodes) {
		t.Errorf("endpoints = %v, want %d", statuses, len(nodes))
	}
	for ep, st := range statuses {
		if st != "NORMAL - UP" {
			t.Errorf("endpoint %s is %q, want \"NORMAL - UP\"", ep, st)
		}
	}
	t.Logf("seed hosts %v, endpoints %v", cl.SeedHosts, statuses)
}
