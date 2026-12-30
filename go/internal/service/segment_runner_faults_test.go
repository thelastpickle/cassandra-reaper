package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

var errSegmentFault = errors.New("injected segment fault")

// errLocksLost is the storage's refusal to update a segment whose locks this instance lost.
var errLocksLost = fmt.Errorf("%w trying to update", storage.ErrNotLeader)

// segmentFaultDao wraps a RepairSegmentDAO: get and update, when set, may fail a call.
type segmentFaultDao struct {
	storage.RepairSegmentDAO
	get    func(s core.RepairSegment, ok bool) error
	update func(s core.RepairSegment) error
}

func (d *segmentFaultDao) GetRepairSegment(ctx context.Context, runID, segmentID core.UUID) (core.RepairSegment, bool, error) {
	s, ok, err := d.RepairSegmentDAO.GetRepairSegment(ctx, runID, segmentID)
	if err == nil && d.get != nil {
		if ferr := d.get(s, ok); ferr != nil {
			return core.RepairSegment{}, false, ferr
		}
	}
	return s, ok, err
}

func (d *segmentFaultDao) UpdateRepairSegment(ctx context.Context, s core.RepairSegment) (bool, error) {
	if d.update != nil {
		if err := d.update(s); err != nil {
			return false, err
		}
	}
	return d.RepairSegmentDAO.UpdateRepairSegment(ctx, s)
}

func (f *segmentRunnerFixture) injectSegmentFaults(t *testing.T, get func(core.RepairSegment, bool) error, update func(core.RepairSegment) error) {
	storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return &segmentFaultDao{RepairSegmentDAO: real, get: get, update: update}
	}})
}

// START moves a STARTED segment to RUNNING only while no SUCCESS/FAILURE was notified and the
// lead is still held; any other START marks the segment failed and writes nothing.
func TestSegmentRunner_startNotificationGoExtra(t *testing.T) {
	cases := []struct {
		name        string
		state       core.SegmentState
		notified    bool
		holdLead    bool
		updateErr   error
		wantState   core.SegmentState
		wantFailed  bool
		wantErr     bool
		wantUpdated bool
	}{
		{name: "running", state: core.SegmentStateStarted, holdLead: true, wantState: core.SegmentStateRunning, wantUpdated: true},
		{name: "already notified", state: core.SegmentStateStarted, notified: true, holdLead: true,
			wantState: core.SegmentStateStarted, wantFailed: true},
		{name: "not started", state: core.SegmentStateNotStarted, holdLead: true,
			wantState: core.SegmentStateNotStarted, wantFailed: true},
		{name: "lead lost", state: core.SegmentStateStarted,
			wantState: core.SegmentStateStarted, wantFailed: true},
		{name: "update fails", state: core.SegmentStateStarted, holdLead: true, updateErr: errSegmentFault,
			wantState: core.SegmentStateStarted, wantErr: true},
		{name: "locks lost before the update", state: core.SegmentStateStarted, holdLead: true, updateErr: errLocksLost,
			wantState: core.SegmentStateStarted, wantFailed: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			resetSegmentRunners(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t)
			f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
				return b.WithState(c.state).WithStartTime(f.ctx.Clock.Now())
			})
			if c.updateErr != nil {
				f.injectSegmentFaults(t, nil, func(core.RepairSegment) error { return c.updateErr })
			}
			sr := f.newRunner(t, time.Second, 0.5)
			seg := f.segment(t)
			if c.holdLead && !sr.takeLead(context.Background(), seg) {
				t.Fatal("takeLead failed")
			}
			sr.successOrFailedNotified.Store(c.notified)

			_, err := sr.handleJmxNotificationForCassandra22(context.Background(),
				progress(management.ProgressEventStart), seg, 1, false, f.proxy)

			if (err != nil) != c.wantErr || (c.wantErr && !errors.Is(err, errSegmentFault)) {
				t.Errorf("err = %v, want error %v", err, c.wantErr)
			}
			if got := f.segment(t).State; got != c.wantState {
				t.Errorf("state = %s, want %s", got, c.wantState)
			}
			if got := sr.segmentFailed.Load(); got != c.wantFailed {
				t.Errorf("segmentFailed = %v, want %v", got, c.wantFailed)
			}
			if got := strings.Contains(logs.String(), "updated segment "+f.segmentID.String()+" with state RUNNING"); got != c.wantUpdated {
				t.Errorf("logged the update = %v, want %v:\n%s", got, c.wantUpdated, logs)
			}
		})
	}
}

// A SUCCESS whose locks were lost before the update is a failure: another instance may repair the
// segment by now. Any other error of the update is returned.
func TestSegmentRunner_successWithoutLocksGoExtra(t *testing.T) {
	for _, c := range []struct {
		err    error
		failed bool
	}{{errLocksLost, true}, {errSegmentFault, false}} {
		t.Run(c.err.Error(), func(t *testing.T) {
			resetSegmentRunners(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t)
			f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
				return b.WithState(core.SegmentStateRunning).WithStartTime(f.ctx.Clock.Now())
			})
			f.injectSegmentFaults(t, nil, func(core.RepairSegment) error { return c.err })
			sr := f.newRunner(t, time.Second, 0.5)
			seg := f.segment(t)
			if !sr.takeLead(context.Background(), seg) {
				t.Fatal("takeLead failed")
			}

			_, err := sr.handleJmxNotificationForCassandra22(context.Background(), progress(management.ProgressEventSuccess), seg, 1, false, f.proxy)

			if c.failed && err != nil || !c.failed && !errors.Is(err, c.err) {
				t.Errorf("err = %v", err)
			}
			if got := sr.segmentFailed.Load(); got != c.failed {
				t.Errorf("segmentFailed = %v, want %v", got, c.failed)
			}
			if got := strings.Contains(logs.String(), "Failed processing SUCCESS notification for segment "+f.segmentID.String()); got != c.failed {
				t.Errorf("logged = %v, want %v", got, c.failed)
			}
			f.assertState(t, core.SegmentStateRunning, 0)
		})
	}
}

// A runner that finds its locks lost leaves the segment to the instance that has them: it neither
// repairs nor postpones it.
func TestSegmentRunner_locksLostBeforeRepairGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		t.Error("repair triggered")
		return 0, nil
	}
	var updates atomic.Int32
	f.injectSegmentFaults(t, nil, func(core.RepairSegment) error { updates.Add(1); return errLocksLost })

	f.newRunner(t, time.Second, 0.5).Run(context.Background())

	f.assertState(t, core.SegmentStateNotStarted, 0)
	f.assertLocksReleased(t)
	if n := updates.Load(); n != 1 {
		t.Errorf("%d updates tried, want 1", n)
	}
	if out := logs.String(); !strings.Contains(out, "Lost the locks of segment "+f.segmentID.String()) || strings.Contains(out, "Failed to connect to a coordinator") {
		t.Errorf("log:\n%s", out)
	}
	if segmentRunnersContains(f.segmentID) {
		t.Error("the runner is still registered")
	}
}

// A repair that has nothing to repair is reported as run; a failing DONE write is not.
func TestSegmentRunner_nothingToRepairResultGoExtra(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "stored", true: "write fails"}[fail], func(t *testing.T) {
			checkNoGoroutineLeak(t)
			resetSegmentRunners(t)
			shortSleeps(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t)
			f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
				[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
				return 0, nil
			}
			if fail {
				f.injectSegmentFaults(t, nil, func(s core.RepairSegment) error {
					if s.State == core.SegmentStateDone {
						return errSegmentFault
					}
					return nil
				})
			}
			sr := f.newRunner(t, time.Second, 0.5)
			seg := f.segment(t)
			if !sr.takeLead(context.Background(), seg) {
				t.Fatal("takeLead failed")
			}

			got := sr.runRepair(context.Background())

			if got == fail {
				t.Errorf("runRepair = %v, want %v", got, !fail)
			}
			if failed := strings.Contains(logs.String(), "Failed to connect to a coordinator node"); failed != fail {
				t.Errorf("logged a failure = %v, want %v:\n%s", failed, fail, logs)
			}
		})
	}
}

// A coordinator that cannot be reached postpones the segment; the log tells whether that worked.
func TestSegmentRunner_unreachableCoordinatorPostponeLogGoExtra(t *testing.T) {
	for _, postponeFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "postponed", true: "postpone fails"}[postponeFails], func(t *testing.T) {
			resetSegmentRunners(t)
			shortSleeps(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t)
			testFacade(t, f.ctx).ConnectEndpointsFn = func(context.Context, core.Cluster, []string) (management.CassandraManagementProxy, error) {
				return nil, &core.ReaperError{Message: "unreachable"}
			}
			var reads atomic.Int32
			if postponeFails {
				f.injectSegmentFaults(t, func(core.RepairSegment, bool) error {
					if reads.Add(1) > 1 {
						return errSegmentFault
					}
					return nil
				}, nil)
			}
			sr := f.newRunner(t, time.Second, 0.5)

			if sr.runRepair(context.Background()) {
				t.Fatal("runRepair = true, want false")
			}

			out := logs.String()
			if got := strings.Contains(out, "Failed to postpone segment"); got != postponeFails {
				t.Errorf("logged postpone failure = %v, want %v:\n%s", got, postponeFails, out)
			}
			if got := strings.Contains(out, "Open files amount for process"); got == postponeFails {
				t.Errorf("logged open files = %v, want %v:\n%s", got, !postponeFails, out)
			}
		})
	}
}

// postponeCurrentSegment answers the storage error that stopped it.
func TestSegmentRunner_postponeCurrentSegmentErrorGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	sr := f.newRunner(t, time.Second, 0.5)
	if err := sr.postponeCurrentSegment(context.Background()); err != nil {
		t.Fatalf("postponeCurrentSegment = %v", err)
	}
	f.assertState(t, core.SegmentStateNotStarted, 1)

	f.injectSegmentFaults(t, func(core.RepairSegment, bool) error { return errSegmentFault }, nil)
	if err := sr.postponeCurrentSegment(context.Background()); !errors.Is(err, errSegmentFault) {
		t.Fatalf("postponeCurrentSegment = %v, want the injected error", err)
	}
}

// The wait for a repair is segment timeout times the attempt, ten times that for incremental.
func TestSegmentRunner_waitTimeoutLogGoExtra(t *testing.T) {
	cases := []struct {
		name        string
		incremental bool
		failCount   int
		want        string
	}{
		{"full, third attempt", false, 2, "status wait will timeout in 30 millis"},
		{"incremental, second attempt", true, 1, "status wait will timeout in 200 millis"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			resetSegmentRunners(t)
			shortSleeps(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t)
			f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder { return b.WithFailCount(c.failCount) })
			f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
				[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
				return 1, nil
			}
			sr, err := NewSegmentRunner(f.ctx, f.ctx.ClusterFacade, f.segmentID, []string{""}, 10*time.Millisecond, 0.5,
				core.RepairParallelismParallel, "reaper",
				core.RepairUnit{KeyspaceName: "reaper", IncrementalRepair: c.incremental},
				[]string{"table1"}, f.parent)
			if err != nil {
				t.Fatal(err)
			}

			sr.Run(context.Background())

			if !strings.Contains(logs.String(), c.want) {
				t.Errorf("log lacks %q:\n%s", c.want, logs)
			}
		})
	}
}

// startAndWait triggers repair 1 and sends START once the runner waits; extra runs after it.
func (f *segmentRunnerFixture) startAndWait(t *testing.T, wg *sync.WaitGroup, extra func(management.RepairStatusHandler)) {
	t.Helper()
	f.onTrigger(t, wg, func(h management.RepairStatusHandler) {
		h.Handle(1, progress(management.ProgressEventStart), "Repair command 1 has started", f.proxy)
		if extra != nil {
			extra(h)
		}
	})
}

// A storage error while waiting is the repair's error, it is not an interruption.
func TestSegmentRunner_waitStorageErrorGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	var failed atomic.Bool
	f.injectSegmentFaults(t, func(s core.RepairSegment, ok bool) error {
		if ok && s.State == core.SegmentStateRunning && failed.CompareAndSwap(false, true) {
			return errSegmentFault
		}
		return nil
	}, nil)
	var wg sync.WaitGroup
	var sr *SegmentRunner
	// A long timeout: START ends the wait by event, so its timing cannot change the outcome.
	f.startAndWait(t, &wg, func(management.RepairStatusHandler) {
		sr.condition.Lock()
		sr.condition.signalAll()
		sr.condition.Unlock()
	})
	sr = f.newRunner(t, 30*time.Second, 0.5)

	sr.Run(context.Background())
	wg.Wait()

	out := logs.String()
	if !strings.Contains(out, "Failed to connect to a coordinator node") {
		t.Errorf("the wait error was swallowed:\n%s", out)
	}
	if strings.Contains(out, "interrupted") {
		t.Errorf("logged an interruption without a cancelled context:\n%s", out)
	}
}

// A cancelled context ends the wait with an interruption, not a failure.
func TestSegmentRunner_cancelDuringWaitLogGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	f.startAndWait(t, &wg, func(management.RepairStatusHandler) { cancel() })
	sr := f.newRunner(t, 30*time.Second, 0.5)

	sr.Run(ctx)
	wg.Wait()

	out := logs.String()
	if !strings.Contains(out, "interrupted") {
		t.Errorf("no interruption logged:\n%s", out)
	}
	if strings.Contains(out, "Failed to connect to a coordinator node") {
		t.Errorf("an interruption was reported as a failure:\n%s", out)
	}
}

// A failing abort, of a running segment or of one that never started, is the repair's error.
func TestSegmentRunner_abortFailureGoExtra(t *testing.T) {
	for _, started := range []bool{true, false} {
		t.Run(map[bool]string{true: "running segment", false: "never started"}[started], func(t *testing.T) {
			checkNoGoroutineLeak(t)
			resetSegmentRunners(t)
			shortSleeps(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t)
			f.injectSegmentFaults(t, nil, func(s core.RepairSegment) error {
				if s.State == core.SegmentStateNotStarted {
					return errSegmentFault
				}
				return nil
			})
			var wg sync.WaitGroup
			if started {
				f.startAndWait(t, &wg, nil)
			} else {
				f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
					[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
					return 1, nil
				}
			}
			sr := f.newRunner(t, 50*time.Millisecond, 0.5)

			sr.Run(context.Background())
			wg.Wait()

			if !strings.Contains(logs.String(), "Failed to connect to a coordinator node") {
				t.Errorf("the abort error was swallowed:\n%s", logs)
			}
		})
	}
}

// While waiting, the lead is renewed after each slice unless the segment is DONE. The runner
// holds the lead (Run takes it first), so START and SUCCESS are applied: START renews, SUCCESS
// renews, the DONE segment breaks the wait without a renewal, and the end of
// processTriggeredSegment renews.
func TestSegmentRunner_waitRenewsLeadGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	clock := testClock(t, f.ctx)
	var wg sync.WaitGroup
	// SUCCESS without COMPLETE does not signal the condition, so the wait ends by its timeout. That
	// timeout is one real-time slice, and START and SUCCESS must both be handled within it: a late
	// SUCCESS would add a renewal or an abort. 5 s leaves room on a loaded machine under -race.
	f.startAndWait(t, &wg, func(h management.RepairStatusHandler) {
		clock.Advance(7 * time.Second)
		h.Handle(1, progress(management.ProgressEventSuccess), "Repair session succeeded in command 1", f.proxy)
	})
	sr := f.newRunner(t, 5*time.Second, 0.5)
	if !sr.takeLead(context.Background(), f.segment(t)) {
		t.Fatal("takeLead failed")
	}

	ran := sr.runRepair(context.Background())
	wg.Wait()

	if !ran {
		t.Fatal("runRepair = false")
	}
	f.assertState(t, core.SegmentStateDone, 0)
	if got := testMetrics(t, f.ctx).TimerCount("io.cassandrareaper.service.SegmentRunner.renewLead"); got != 3 {
		t.Errorf("renewLead calls = %d, want 3", got)
	}
	if !strings.Contains(logs.String(), "was repaired in 7 seconds") {
		t.Errorf("repair duration not logged as 7 seconds:\n%s", logs)
	}
}

// After a failure and its COMPLETE the wait ends at once; it does not keep polling until the
// segment timeout.
func TestSegmentRunner_waitEndsAfterFailureGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	var wg sync.WaitGroup
	f.onTrigger(t, &wg, func(h management.RepairStatusHandler) {
		h.Handle(1, progress(management.ProgressEventStart), "Repair command 1 has started", f.proxy)
		h.Handle(1, progress(management.ProgressEventError), "Repair command 1 has failed", f.proxy)
		h.Handle(1, progress(management.ProgressEventComplete), "Repair command 1 has finished", f.proxy)
	})
	sr := f.newRunner(t, 30*time.Second, 0.5)
	done := make(chan struct{})
	go func() {
		defer close(done)
		sr.Run(context.Background())
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run kept waiting for the segment timeout after the repair failed and completed")
	}
	wg.Wait()
	f.assertState(t, core.SegmentStateNotStarted, 2)
}

// A failing snapshot clean-up after a failed session is logged, a successful one is not.
func TestSegmentRunner_errorSnapshotCleanupLogGoExtra(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "cleaned", true: "cleanup fails"}[fail], func(t *testing.T) {
			resetSegmentRunners(t)
			shortSleeps(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t)
			if fail {
				storage.WithFaults(testStorage(t, f.ctx), storage.Faults{ClusterDao: func(real storage.ClusterDAO) storage.ClusterDAO {
					return failingClusterDao{real}
				}})
			}
			sr := f.newRunner(t, time.Second, 0.5)
			f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
				return b.WithState(core.SegmentStateStarted).WithStartTime(f.ctx.Clock.Now())
			})
			if !sr.takeLead(context.Background(), f.segment(t)) {
				t.Fatal("takeLead failed")
			}

			sr.Handle(0, progress(management.ProgressEventError),
				"Repair session 883fd090-12f1-11e5-94c5-03d4762e50b7 failed", f.proxy)

			if got := strings.Contains(logs.String(), "Failed to clear snapshots for segment"); got != fail {
				t.Errorf("logged cleanup failure = %v, want %v:\n%s", got, fail, logs)
			}
		})
	}
}

type failingClusterDao struct{ storage.ClusterDAO }

func (failingClusterDao) GetCluster(context.Context, string) (core.Cluster, error) {
	return core.Cluster{}, errSegmentFault
}

// Every coordinator gets its snapshot cleared; a proxy error is logged only when it happens.
func TestSegmentRunner_tryClearSnapshotsEveryCoordinatorGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	sr, err := NewSegmentRunner(f.ctx, f.ctx.ClusterFacade, f.segmentID, []string{"a", "b"}, time.Second, 0.5,
		core.RepairParallelismParallel, "reaper", core.RepairUnit{KeyspaceName: "reaper"}, []string{"table1"}, f.parent)
	if err != nil {
		t.Fatal(err)
	}
	const id = "883fd090-12f1-11e5-94c5-03d4762e50b7"

	if err := sr.tryClearSnapshots(context.Background(), "session "+id); err != nil {
		t.Fatal(err)
	}
	if got := f.proxy.CallCount("ClearSnapshot"); got != 2 {
		t.Errorf("ClearSnapshot calls = %d, want 2", got)
	}
	if strings.Contains(logs.String(), "failed to clear snapshot") {
		t.Errorf("logged a failure without one:\n%s", logs)
	}
	f.proxy.ClearSnapshotFn = func(context.Context, string, ...string) error { return errSegmentFault }
	if err := sr.tryClearSnapshots(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "failed to clear snapshot "+id+" in keyspace reaper") {
		t.Errorf("proxy failure not logged:\n%s", logs)
	}
}

// A segment with a start but no end time is an error that is logged and applies no delay.
func TestSegmentRunner_intensityDelayWithOnlyStartGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		return b.WithState(core.SegmentStateRunning).WithStartTime(f.ctx.Clock.Now())
	})
	sr := f.newRunner(t, time.Second, 0.5)

	d, err := sr.intensityBasedDelayMillis(context.Background(), 0.5)

	if err != nil || d != 0 {
		t.Errorf("delay = %d, %v; want 0", d, err)
	}
	if !strings.Contains(logs.String(), "This should not happen") {
		t.Errorf("no error logged:\n%s", logs)
	}
}

// The intensity delay renews the lead while it lasts, and a zero delay does not wait.
func TestSegmentRunner_applyIntensityDelayGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	now := f.ctx.Clock.Now()
	f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		return b.WithState(core.SegmentStateDone).WithStartTime(now.Add(-100 * time.Millisecond)).WithEndTime(now)
	})
	sr := f.newRunner(t, time.Second, 0.5)
	seg := f.segment(t)
	if !sr.takeLead(context.Background(), seg) {
		t.Fatal("takeLead failed")
	}
	name := "io.cassandrareaper.service.SegmentRunner.renewLead"
	before := testMetrics(t, f.ctx).TimerCount(name)

	if err := sr.applyIntensityDelay(context.Background(), seg); err != nil {
		t.Fatal(err)
	}
	if got := testMetrics(t, f.ctx).TimerCount(name); got == before {
		t.Error("the lead was not renewed during the delay")
	}

	// A zero delay returns at once, even with a tick far longer than the test.
	intensityDelayTick = time.Hour
	sr.intensity = 1 // a 1 ms minimum duration at intensity 1 needs no delay
	f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		return b.WithStartTime(now).WithEndTime(now)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sr.applyIntensityDelay(ctx, seg); err != nil {
		t.Errorf("zero delay: %v", err)
	}
}

// Run does not warn about the intensity delay when it applied it.
func TestSegmentRunner_runWithoutDelayFailureLogGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	logs := repairRunnerLogs(t)
	f := newSegmentRunnerFixture(t)
	f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		return 0, nil
	}
	f.newRunner(t, time.Second, 0.5).Run(context.Background())

	if strings.Contains(logs.String(), "Failed to apply intensity based delay") {
		t.Errorf("warned about a delay that applied:\n%s", logs)
	}
}

func TestJavaConversionsSaturateGoExtra(t *testing.T) {
	nan := func() float64 { var z float64; return z / z }()
	if got := javaLong(nan); got != 0 {
		t.Errorf("javaLong(NaN) = %d", got)
	}
	if got := javaLong(1e30); got != 1<<63-1 {
		t.Errorf("javaLong(1e30) = %d", got)
	}
	if got := javaLong(-1e30); got != -1<<63 {
		t.Errorf("javaLong(-1e30) = %d", got)
	}
	if got := javaLong(-3.9); got != -3 {
		t.Errorf("javaLong(-3.9) = %d", got)
	}
	for in, want := range map[float64]int32{
		1e30: 2147483647, 2147483647: 2147483647, 2147483646.9: 2147483646,
		-1e30: -2147483648, -2147483648: -2147483648, -7.5: -7,
	} {
		if got := javaIntFromDouble(in); got != want {
			t.Errorf("javaIntFromDouble(%v) = %d, want %d", in, got, want)
		}
	}
	if got := javaIntFromDouble(nan); got != 0 {
		t.Errorf("javaIntFromDouble(NaN) = %d", got)
	}
}

func TestGetOpenFilesAmountCountsDescriptorsGoExtra(t *testing.T) {
	if n := getOpenFilesAmount(); n < 3 {
		t.Fatalf("getOpenFilesAmount() = %d, want the process's descriptors (at least stdin, stdout, stderr)", n)
	}
}

// javaLong saturates at 2^63 itself, whose plain conversion is undefined.
func TestJavaLongAtTheEdgesGoExtra(t *testing.T) {
	if got := javaLong(math.Ldexp(1, 63)); got != math.MaxInt64 {
		t.Errorf("javaLong(2^63) = %d", got)
	}
	if got := javaLong(-math.Ldexp(1, 63)); got != math.MinInt64 {
		t.Errorf("javaLong(-2^63) = %d", got)
	}
}
