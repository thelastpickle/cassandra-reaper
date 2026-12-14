package service

// Worked example for the RGO-20 harness: RepairRunnerTest.testGetRunningRepairRunIds and
// testGetRunningRepairRunIdsEmpty, with RepairRunnerTest.setUp's Mockito runners.
//
// RepairRunner doesn't exist yet, so this file declares a test-local runnerInfo interface, a
// fakeRunner and a getRunningRepairRunIDs stub. RGO-25 deletes the stub and runnerInfo, and
// points these tests at the real RepairRunner.getRunningRepairRunIds (Java:
// RepairRunner.getRunningRepairRunIds), keeping the setup and assertions as they are.

import (
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// runnerInfo is the part of RepairRunner getRunningRepairRunIds reads. RGO-25 deletes it.
type runnerInfo interface {
	GetClusterName() string
	IsRunning() bool
}

// fakeRunner is Java's mock(RepairRunner.class) with getClusterName and isRunning stubbed.
type fakeRunner struct {
	clusterName string
	running     bool
}

func (r fakeRunner) GetClusterName() string { return r.clusterName }
func (r fakeRunner) IsRunning() bool        { return r.running }

// getRunningRepairRunIDs is a stand-in for RepairRunner.getRunningRepairRunIds. RGO-25 deletes it.
func getRunningRepairRunIDs(currentRunners map[core.UUID]runnerInfo, currentClusterName string) []core.UUID {
	var ids []core.UUID
	for id, r := range currentRunners {
		if r.IsRunning() && r.GetClusterName() == currentClusterName {
			ids = append(ids, id)
		}
	}
	return ids
}

// Java: RepairRunnerTest.setUp (the currentRunners part): 3 runners for cluster1, 1 for cluster2.
func repairRunnerTestCurrentRunners() map[core.UUID]runnerInfo {
	currentRunners := map[core.UUID]runnerInfo{}
	for range 3 {
		currentRunners[core.NewTimeUUID()] = fakeRunner{clusterName: "cluster1", running: true}
	}
	currentRunners[core.NewTimeUUID()] = fakeRunner{clusterName: "cluster2", running: true}
	return currentRunners
}

func TestRepairRunner_testGetRunningRepairRunIds(t *testing.T) {
	currentRunners := repairRunnerTestCurrentRunners()
	currentClusterName := "cluster1"
	actualIDs := getRunningRepairRunIDs(currentRunners, currentClusterName)
	if len(actualIDs) != 3 {
		t.Errorf("Expected 3 running repair run IDs: got %d", len(actualIDs))
	}

	otherCurrentClusterName := "cluster2"
	actualIDs = getRunningRepairRunIDs(currentRunners, otherCurrentClusterName)
	if len(actualIDs) != 1 {
		t.Errorf("Expected 1 running repair run IDs: got %d", len(actualIDs))
	}
}

func TestRepairRunner_testGetRunningRepairRunIdsEmpty(t *testing.T) {
	currentRunners := repairRunnerTestCurrentRunners()
	currentClusterName := "cluster3"
	actualIDs := getRunningRepairRunIDs(currentRunners, currentClusterName)
	if len(actualIDs) != 0 {
		t.Errorf("Expected no running repair run ID: got %d", len(actualIDs))
	}
}
