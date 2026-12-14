package enginetest

import (
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func TestTestConfig_portsDefaultConfig(t *testing.T) {
	c := TestConfig()
	if !c.EnableCrossOrigin {
		t.Error("EnableCrossOrigin = false, want true")
	}
	if c.HangingRepairTimeoutMins != 30 {
		t.Errorf("HangingRepairTimeoutMins = %d, want 30", c.HangingRepairTimeoutMins)
	}
	if c.RepairIntensity != 0.9 {
		t.Errorf("RepairIntensity = %v, want 0.9", c.RepairIntensity)
	}
	if c.RepairParallelism != core.RepairParallelismDatacenterAware {
		t.Errorf("RepairParallelism = %v, want DATACENTER_AWARE", c.RepairParallelism)
	}
	if c.RepairRunThreadCount != 15 {
		t.Errorf("RepairRunThreadCount = %d, want 15", c.RepairRunThreadCount)
	}
	if c.ScheduleDaysBetween != 1 {
		t.Errorf("ScheduleDaysBetween = %d, want 1", c.ScheduleDaysBetween)
	}
	if c.StorageType != "memory" {
		t.Errorf("StorageType = %q, want memory", c.StorageType)
	}
	if c.AutoScheduling.Enabled {
		t.Error("AutoScheduling.Enabled = true, want false")
	}
	if c.DatacenterAvailability != config.DatacenterAvailabilityAll {
		t.Errorf("DatacenterAvailability = %v, want ALL", c.DatacenterAvailability)
	}
}

func TestTestConfig_otherFieldsKeepTheirDefaults(t *testing.T) {
	want, _, err := config.Load(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	c := TestConfig()
	if c.SegmentCountPerNode != want.SegmentCountPerNode || c.MaxPendingCompactions != want.MaxPendingCompactions ||
		c.MaxParallelRepairs != want.MaxParallelRepairs {
		t.Fatalf("defaults changed: got %+v", c)
	}
}

func TestTestConfig_freshCopyEachCall(t *testing.T) {
	a, b := TestConfig(), TestConfig()
	a.RepairRunThreadCount = 1
	if b.RepairRunThreadCount != 15 {
		t.Fatal("TestConfig returned a shared config")
	}
}
