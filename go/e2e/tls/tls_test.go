//go:build e2e

package tlse2e

import "testing"

// Scenarios run in source order (Go runs top-level tests in source order). Each uses its own
// Reaper service, so they share only the Cassandra nodes.

// Test01_global_repair: with the global keystore and truststore, Reaper registers the cluster
// over mTLS, sees both nodes and repairs to DONE.
func Test01_global_repair(t *testing.T) {
	scenario(t, "reaper-global")
	if st, body := register(t, "reaper-global", "cassandra-1"); st < 200 || st > 299 {
		t.Fatalf("register: %d %s", st, body)
	}
	assertNodesUp(t, "reaper-global")
	repairToDone(t, "reaper-global", ksGlobal)
}

// Test02_per_cluster_repair: with only REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR, Reaper picks
// testcluster-keystore.jks / testcluster-truststore.jks: by the @name at registration, by the
// stored cluster name afterwards (the two must agree).
func Test02_per_cluster_repair(t *testing.T) {
	scenario(t, "reaper-dir")
	if st, body := register(t, "reaper-dir", "cassandra-1@"+clusterName); st < 200 || st > 299 {
		t.Fatalf("register: %d %s", st, body)
	}
	assertNodesUp(t, "reaper-dir") // GET /cluster/testcluster must answer 200
	repairToDone(t, "reaper-dir", ksDir)
}
