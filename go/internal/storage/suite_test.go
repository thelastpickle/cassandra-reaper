package storage_test

import (
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/storagetest"
)

// sqliteBackend is the SQLite storage for the shared suites.
func sqliteBackend(t *testing.T) storagetest.Backend {
	t.Helper()
	s, err := storage.NewStorage("", storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return storagetest.Backend{Clusters: s.ClusterDao(), Units: s.RepairUnitDao(), Runs: s.RepairRunDao(), Schedules: s.RepairScheduleDao(),
		Segments: s.RepairSegmentDao(), Now: time.Now, LockNodes: func(t *testing.T, runID, segmentID core.UUID, nodes ...string) {
			t.Helper()
			if !s.LockRunningRepairsForNodes(runID, segmentID, nodes) {
				t.Fatalf("cannot lock %v", nodes)
			}
		}, Behaviour: storagetest.Behaviour{
			NormalisesNames: true,
			MissingCluster:  "No cluster found with name: ",
			MissingUnit:     "No repair unit found with id: ",
			ReusesUnits:     true,
			FindsByTarget:   true,
		}}
}

func TestSuite_clusterDAO(t *testing.T)    { storagetest.TestClusterDAO(t, sqliteBackend(t)) }
func TestSuite_repairUnitDAO(t *testing.T) { storagetest.TestRepairUnitDAO(t, sqliteBackend(t)) }
func TestSuite_repairRunDAO(t *testing.T)  { storagetest.TestRepairRunDAO(t, sqliteBackend(t)) }
func TestSuite_repairSegmentDAO(t *testing.T) {
	storagetest.TestRepairSegmentDAO(t, sqliteBackend(t))
}
func TestSuite_repairScheduleDAO(t *testing.T) {
	storagetest.TestRepairScheduleDAO(t, sqliteBackend(t))
}
