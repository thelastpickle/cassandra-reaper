package service

import (
	"context"
	"math/big"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// A segment that shares only the end token with the replacement, or only its unit, is not it.
func TestRepairRunner_findSegmentByRangeExcludingNeedsWholeRangeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	bg := context.Background()
	mk := func(start, end int64) core.RepairSegmentBuilder {
		seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(start), big.NewInt(end))).Build()
		if err != nil {
			t.Fatal(err)
		}
		return core.NewRepairSegmentBuilder(seg, f.unit.ID)
	}
	run, err := f.ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(f.cluster.Name, f.unit.ID).
		WithIntensity(0.5).WithSegmentCount(3).WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"table1"}),
		[]core.RepairSegmentBuilder{mk(0, 100), mk(50, 100), mk(0, 70)})
	if err != nil {
		t.Fatal(err)
	}
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, run.ID)
	if err != nil || len(segs) != 3 {
		t.Fatalf("segments = %v, %v", segs, err)
	}
	var original core.RepairSegment
	for _, s := range segs {
		if s.StartToken().Cmp(big.NewInt(0)) == 0 && s.EndToken().Cmp(big.NewInt(100)) == 0 {
			original = s
		}
	}
	f.run = run
	r := f.newRunner(t)

	got, found, err := r.findSegmentByRangeExcluding(bg, original, original)

	if err != nil || found {
		t.Errorf("findSegmentByRangeExcluding = %v, %v, %v; want no match (the others share only one token)", got.ID, found, err)
	}
}
