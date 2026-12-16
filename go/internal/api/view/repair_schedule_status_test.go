package view

// Port of RepairScheduleStatusTest.

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// repairScheduleStatusTestData is the Java test's object: no-argument constructor, then setters
// (setIntensity does not round), id fixed instead of Uuids.timeBased().
func repairScheduleStatusTestData() RepairScheduleStatus {
	return RepairScheduleStatus{
		ClusterName:       ptr("testCluster"),
		ColumnFamilies:    []string{},
		CreationTime:      time.UnixMilli(0).UTC(),
		DaysBetween:       2,
		ID:                scheduleID,
		Intensity:         0.75,
		KeyspaceName:      ptr("testKeyspace"),
		Owner:             ptr("testuser"),
		RepairParallelism: ptr(core.RepairParallelismParallel),
		State:             ptr(core.ScheduleStateActive),
	}
}

func TestRepairScheduleStatus_testJacksonJSONParsing(t *testing.T) {
	data := repairScheduleStatusTestData()
	data.ID = core.NewTimeUUID()
	b, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	var after map[string]any
	if err := json.Unmarshal(b, &after); err != nil {
		t.Fatal(err)
	}
	var creation isoTime
	if err := json.Unmarshal(must(json.Marshal(after["creation_time"])), &creation); err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		name      string
		got, want any
	}{
		{"cluster_name", after["cluster_name"], "testCluster"},
		{"column_families", after["column_families"], []any{}},
		{"creation_time", creation.t, data.CreationTime},
		{"scheduled_days_between", after["scheduled_days_between"], 2.0},
		{"id", after["id"], data.ID.String()},
		{"intensity", after["intensity"], 0.75},
		{"incremental_repair", after["incremental_repair"], false},
		{"subrange_incremental_repair", after["subrange_incremental_repair"], false},
		{"keyspace_name", after["keyspace_name"], "testKeyspace"},
		{"repair_parallelism", after["repair_parallelism"], "PARALLEL"},
		{"state", after["state"], "ACTIVE"},
	}
	for _, c := range checks {
		if g, w := must(json.Marshal(c.got)), must(json.Marshal(c.want)); string(g) != string(w) {
			t.Errorf("%s = %s, want %s", c.name, g, w)
		}
	}
}
