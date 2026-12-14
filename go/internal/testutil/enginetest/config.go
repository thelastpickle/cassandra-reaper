package enginetest

import (
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// TestConfig returns a fresh copy of the engine tests' configuration: what config.Load yields
// for an empty environment, with the values Java's TestRepairConfiguration.defaultConfig sets.
//
// Not ported: withSegmentCount(200), because the deprecated segmentCount has no Go field.
//
// Java: TestRepairConfiguration.defaultConfig
func TestConfig() *config.Config {
	c, _, err := config.Load(func(string) (string, bool) { return "", false })
	if err != nil {
		panic("enginetest: config.Load with an empty environment failed: " + err.Error())
	}
	c.EnableCrossOrigin = true
	c.HangingRepairTimeoutMins = 30
	c.RepairIntensity = 0.9
	c.RepairParallelism = core.RepairParallelismDatacenterAware
	c.RepairRunThreadCount = 15
	c.ScheduleDaysBetween = 1
	c.StorageType = "memory"         // Go storage is always SQLite whatever this says.
	c.AutoScheduling.Enabled = false // defaultAutoSchedulingConfigBuilder().thatIsDisabled()
	c.DatacenterAvailability = config.DatacenterAvailabilityAll
	return c
}

// FixedNow is where the engine test context's fake clock starts.
var FixedNow = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
