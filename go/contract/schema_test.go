//go:build contract

package contract

import (
	"strings"
	"sync"
	"testing"
	"time"
)

// The compose node's cluster: its name is the image's "Test Cluster", which Reaper stores under
// its symbolic name; both Reapers reach the node as "cassandra" on the compose network.
const (
	clusterName = "testcluster"
	seedHost    = "cassandra"
	// testKeyspace holds the tables repair runs work on; scheduleKeyspace the schedules' own
	// table, so a schedule's repair unit never conflicts with a run's.
	testKeyspace     = "contract_ks"
	scheduleKeyspace = "contract_sched"
)

// schemaCQL creates the test keyspaces (one node, RF 1).
var schemaCQL = strings.Join([]string{
	"CREATE KEYSPACE IF NOT EXISTS " + testKeyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
	"CREATE TABLE IF NOT EXISTS " + testKeyspace + ".t1 (id int PRIMARY KEY, v text)",
	"CREATE TABLE IF NOT EXISTS " + testKeyspace + ".t2 (id int PRIMARY KEY, v text)",
	"CREATE KEYSPACE IF NOT EXISTS " + scheduleKeyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
	"CREATE TABLE IF NOT EXISTS " + scheduleKeyspace + ".t1 (id int PRIMARY KEY, v text)",
}, "; ") + ";"

var (
	schemaOnce sync.Once
	schemaErr  error
)

// ensureSchema creates the test keyspaces on the compose node, once per process, with cqlsh in
// the node's container. Against external servers (CONTRACT_JAVA_URL / CONTRACT_GO_URL) there is
// no node to reach: it logs that the schema must already exist.
func ensureSchema(t *testing.T) {
	t.Helper()
	if cassandraMgmtURL == "" {
		t.Log("external servers: not creating the schema; " + testKeyspace + " and " + scheduleKeyspace + " must exist")
		return
	}
	schemaOnce.Do(func() {
		// The readiness probe answers before CQL may accept clients; retry for a while.
		for try := 0; try < 30; try++ {
			if _, schemaErr = compose("exec", "-T", "cassandra", "cqlsh", "-e", schemaCQL); schemaErr == nil {
				return
			}
			time.Sleep(2 * time.Second)
		}
	})
	if schemaErr != nil {
		t.Fatalf("creating the test schema: %v", schemaErr)
	}
}
