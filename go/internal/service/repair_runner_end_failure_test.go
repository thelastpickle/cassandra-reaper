package service

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

type runnerFailingUpdateRunDao struct{ storage.RepairRunDAO }

func (runnerFailingUpdateRunDao) UpdateRepairRun(context.Context, core.RepairRun) (bool, error) {
	return false, errSegmentFault
}

// When the last segment is done but the run cannot be ended, startNextSegment fails.
func TestRepairRunner_startNextSegmentEndFailureGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	segmentsBusyCluster(t, f.ctx)
	bg := context.Background()
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, f.run.ID)
	if err != nil {
		t.Fatal(err)
	}
	done, err := segs[0].With().WithState(core.SegmentStateDone).
		WithStartTime(f.ctx.Clock.Now()).WithEndTime(f.ctx.Clock.Now()).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairSegmentDao().UpdateRepairSegment(bg, done); err != nil {
		t.Fatal(err)
	}
	r, err := NewRepairRunner(bg, f.ctx, f.run.ID, f.ctx.ClusterFacade, runnerFailingUpdateRunDao{f.ctx.Storage.RepairRunDao()})
	if err != nil {
		t.Fatal(err)
	}

	if err := r.startNextSegment(bg); err == nil {
		t.Fatal("startNextSegment = nil, want the error of ending the run")
	}
}

// A segment found NOT_STARTED when the wait ends is aborted, and a failing abort is the error.
func TestSegmentRunner_resetSegmentAbortFailureGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	var armed atomic.Bool
	f.injectSegmentFaults(nil, func(s core.RepairSegment) error {
		if armed.Load() && s.State == core.SegmentStateNotStarted {
			return errSegmentFault
		}
		return nil
	})
	var wg sync.WaitGroup
	f.proxy.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType,
		_ []string, _ management.RepairStatusHandler, _ []core.RingRange, _ int) (int, error) {
		wg.Go(func() {
			<-f.parent.triggered
			f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
				return b.WithState(core.SegmentStateNotStarted).WithStartTime(time.Time{})
			})
			armed.Store(true)
		})
		return 1, nil
	}
	sr := f.newRunner(t, 100*time.Millisecond, 0.5)

	sr.Run(context.Background())
	wg.Wait()

	if !strings.Contains(logs.String(), "Failed to connect to a coordinator node") {
		t.Errorf("the abort error was swallowed:\n%s", logs)
	}
}
