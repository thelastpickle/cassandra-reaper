package service

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage/cassandra"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

var errRenewal = errors.New("CAS operation result is unknown")

// shortLeads cuts the minute between renewals to period, and the time a lead is relied on to hold.
func shortLeads(t *testing.T, period, hold time.Duration) {
	t.Helper()
	oldPeriod, oldRetry, oldHold := leadRenewPeriod, leadRetryDelay, leadHold
	leadRenewPeriod, leadRetryDelay, leadHold = period, 5*time.Millisecond, hold
	t.Cleanup(func() { leadRenewPeriod, leadRetryDelay, leadHold = oldPeriod, oldRetry, oldHold })
}

// renewalFixture is a runner whose repair notifies START, waits for finish, then notifies the rest.
func renewalFixture(t *testing.T, incremental bool) (f *segmentRunnerFixture, d *fakeDistributed, started, finish chan struct{}) {
	t.Helper()
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f = newSegmentRunnerFixture(t, enginetest.UnitIncremental(incremental))
	d = distribute(f.ctx, 1)
	started, finish = make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	f.onTrigger(t, &wg, func(h management.RepairStatusHandler) {
		h.Handle(1, progress(management.ProgressEventStart), "", f.proxy)
		close(started)
		<-finish
		h.Handle(1, progress(management.ProgressEventSuccess), "", f.proxy)
		h.Handle(1, progress(management.ProgressEventComplete), "", f.proxy)
	})
	return f, d, started, finish
}

// runs starts a runner with a timeout that no test reaches, and returns what ends with it.
func (f *segmentRunnerFixture) runs(t *testing.T) <-chan struct{} {
	t.Helper()
	sr := f.newRunner(t, time.Minute, 1)
	sr.unit = f.unit
	done := make(chan struct{})
	go func() {
		defer close(done)
		sr.Run(context.Background())
	}()
	return done
}

func awaitClosed(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(20 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func (d *fakeDistributed) injectSegmentFaults(get func(core.RepairSegment, bool) error, update func(core.RepairSegment) error) {
	storage.WithFaults(d.Store.(*storage.Storage), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
		return &segmentFaultDao{RepairSegmentDAO: real, get: get, update: update}
	}})
}

// failRenewals makes the renewals of the lead or the locks give what fail says, until it is nil.
func (d *fakeDistributed) failRenewals(fail func() error) {
	d.onRenew = func() (bool, error) { err := fail(); return err == nil, err }
}

// A renewal whose result is unknown, at any point of a repair, costs nothing: the locks are kept, and
// the repair ends DONE.
func TestSegmentRunner_renewalFailsOnceGoExtra(t *testing.T) {
	for _, incremental := range []bool{false, true} {
		for _, at := range []string{"START", "wait", "SUCCESS"} {
			t.Run(map[bool]string{false: "full ", true: "incremental "}[incremental]+at, func(t *testing.T) {
				period := time.Hour
				if at == "wait" {
					period = 20 * time.Millisecond
				}
				shortLeads(t, period, time.Minute)
				f, d, started, finish := renewalFixture(t, incremental)
				var armed atomic.Bool
				failed := make(chan struct{})
				d.failRenewals(func() error {
					if armed.CompareAndSwap(true, false) {
						close(failed)
						return errRenewal
					}
					return nil
				})
				armed.Store(at == "START")
				done := f.runs(t)
				awaitClosed(t, started, "START")
				if at != "START" {
					armed.Store(true)
				}
				if at == "wait" {
					awaitClosed(t, failed, "the renewal")
					time.Sleep(5 * period)
				}
				close(finish)
				awaitClosed(t, done, "the runner")
				awaitClosed(t, failed, "the renewal")

				f.assertState(t, core.SegmentStateDone, 0)
				if n := f.proxy.CallCount("CancelAllRepairs"); n != 0 {
					t.Errorf("repairs cancelled %d times, want 0", n)
				}
			})
		}
	}
}

// renewLead tries three times, unless the lead would end or the runner is stopped meanwhile, and counts
// one failure.
func TestSegmentRunner_renewalAttemptsGoExtra(t *testing.T) {
	if leadRetryDelay != 2*time.Second || leadHold != 80*time.Second {
		t.Errorf("retry after %s, hold for %s; want 2s, 80s (the lead lasts 90 s)", leadRetryDelay, leadHold)
	}
	stopped, stop := context.WithCancel(context.Background())
	stop()
	for _, c := range []struct {
		name string
		ctx  context.Context
		hold time.Duration
		want int
	}{
		{"holds", context.Background(), time.Minute, 3},
		{"ends", context.Background(), 0, 1},
		{"stopped", stopped, time.Minute, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			resetSegmentRunners(t)
			shortLeads(t, time.Minute, c.hold)
			f := newSegmentRunnerFixture(t)
			d := distribute(f.ctx, 1)
			sr := f.newRunner(t, time.Minute, 1)
			if !sr.takeLead(context.Background(), f.segment(t)) {
				t.Fatal("takeLead failed")
			}
			tries := 0
			d.failRenewals(func() error { tries++; return errRenewal })
			if held, err := sr.renewLead(c.ctx, f.segment(t)); held || !errors.Is(err, errRenewal) {
				t.Errorf("renewLead = %v, %v; want the error", held, err)
			}
			if tries != c.want {
				t.Errorf("%d tries, want %d", tries, c.want)
			}
			if n := testMetrics(t, f.ctx).CounterValue("io.cassandrareaper.service.SegmentRunner.renewLead.failed"); n != 1 {
				t.Errorf("renewLead.failed = %d, want 1", n)
			}
			if locks, err := f.ctx.Storage.GetLockedSegmentsForRun(context.Background(), f.runID); err != nil || len(locks) != 1 {
				t.Errorf("locks = %v, %v; want them kept", locks, err)
			}
		})
	}
}

// The manager knows which segments its runners have, until they return.
func TestRepairManager_runsHereGoExtra(t *testing.T) {
	shortLeads(t, time.Hour, time.Hour)
	f, _, started, finish := renewalFixture(t, false)
	m := newRepairManagerForTest(t, f.ctx, time.Hour)
	done, err := m.submitSegment(f.newRunner(t, time.Minute, 1))
	if err != nil {
		t.Fatal(err)
	}
	awaitClosed(t, started, "START")
	if !m.runsHere(f.segmentID) || m.runsHere(f.runID) {
		t.Error("the segment alone is not known to run here")
	}
	close(finish)
	awaitClosed(t, done, "the runner")
	if m.runsHere(f.segmentID) || len(m.running) != 0 {
		t.Errorf("still running: %v", m.running)
	}
}

// A lead that cannot be renewed for as long as it is relied on ends the repair while it still
// holds: the segment is postponed, and its repair cancelled.
func TestSegmentRunner_renewalKeepsFailingGoExtra(t *testing.T) {
	for _, incremental := range []bool{false, true} {
		t.Run(map[bool]string{false: "full", true: "incremental"}[incremental], func(t *testing.T) {
			const hold = 300 * time.Millisecond
			shortLeads(t, 50*time.Millisecond, hold)
			f, d, started, finish := renewalFixture(t, incremental)
			defer close(finish)
			var down atomic.Bool
			var renewals atomic.Int32
			d.failRenewals(func() error {
				if down.Load() {
					renewals.Add(1)
					return errRenewal
				}
				return nil
			})
			begin := time.Now()
			done := f.runs(t)
			awaitClosed(t, started, "START")
			down.Store(true)
			awaitClosed(t, done, "the runner")

			if took := time.Since(begin); took < hold {
				t.Errorf("gave up after %s, want the %s that the lead holds", took, hold)
			}
			if renewals.Load() < 5 {
				t.Errorf("%d renewals tried, want many", renewals.Load())
			}
			f.assertState(t, core.SegmentStateNotStarted, 1)
			if n := f.proxy.CallCount("CancelAllRepairs"); n != 1 {
				t.Errorf("repairs cancelled %d times, want 1", n)
			}
			if locks, err := f.ctx.Storage.GetLockedSegmentsForRun(context.Background(), f.runID); err != nil || len(locks)+len(d.leads) != 0 {
				t.Errorf("locks = %v, %v, leads = %v; want none", locks, err, d.leads)
			}
		})
	}
}

// A runner that lost its locks stops at the next renewal and cancels its repair, though it may no
// longer write to the segment; so does one that cannot read how its repair ended.
func TestSegmentRunner_cancelsWhatItCannotAbortGoExtra(t *testing.T) {
	t.Run("locks lost", func(t *testing.T) {
		shortLeads(t, 20*time.Millisecond, time.Minute)
		f, d, started, finish := renewalFixture(t, false)
		defer close(finish)
		var lost atomic.Bool
		d.injectSegmentFaults(nil, func(core.RepairSegment) error {
			if lost.Load() {
				return errLocksLost
			}
			return nil
		})
		d.onRenew = func() (bool, error) { return !lost.Load(), nil }
		done := f.runs(t)
		awaitClosed(t, started, "START")
		lost.Store(true)
		awaitClosed(t, done, "the runner")

		f.assertState(t, core.SegmentStateRunning, 0) // the new owner's, or the next orphan check's
		if n := f.proxy.CallCount("CancelAllRepairs"); n != 1 {
			t.Errorf("repairs cancelled %d times, want 1", n)
		}
	})
	t.Run("storage down", func(t *testing.T) {
		shortLeads(t, 20*time.Millisecond, time.Minute)
		f, d, started, finish := renewalFixture(t, false)
		defer close(finish)
		var down atomic.Bool
		d.injectSegmentFaults(func(core.RepairSegment, bool) error {
			if down.Load() {
				return errSegmentFault
			}
			return nil
		}, nil)
		done := f.runs(t)
		awaitClosed(t, started, "START")
		down.Store(true)
		awaitClosed(t, done, "the runner")

		if n := f.proxy.CallCount("CancelAllRepairs"); n != 1 {
			t.Errorf("repairs cancelled %d times, want 1", n)
		}
	})
}

// renewalFailingStorage is Cassandra storage whose renewals of the locks fail while down is set.
type renewalFailingStorage struct {
	*cassandra.Storage
	down atomic.Bool
}

func (s *renewalFailingStorage) RenewRunningRepairsForNodes(ctx context.Context, runID, segmentID core.UUID, nodes []string) (bool, error) {
	if s.down.Load() {
		return false, errRenewal
	}
	return s.Storage.RenewRunningRepairsForNodes(ctx, runID, segmentID, nodes)
}

// renewalRun stores a RUNNING run of one segment on node.
func renewalRun(t *testing.T, ctx *AppContext, node string) core.RepairRun {
	t.Helper()
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"), enginetest.UnitTimeout(30))
	seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(0), big.NewInt(100))).
		WithReplicas(map[string]string{node: "dc1"}).Build()
	if err != nil {
		t.Fatal(err)
	}
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(context.Background(), core.NewRepairRunBuilder(cluster.Name, unit.ID).WithIntensity(1).
		WithSegmentCount(1).WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"reaper"}),
		[]core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(seg, unit.ID)})
	if err != nil {
		t.Fatal(err)
	}
	segmentsSetRunning(t, ctx, run)
	return run
}

// An instance that is alone loses the locks of the segment it repairs, as when Cassandra was away for
// longer than they last. It stops the repair, finds the segment without a lead and repairs it again.
func TestRepairManager_aloneRecoversLostLocksGoExtra(t *testing.T) {
	const node = "127.0.0.1"
	keyspace, bg := cassandratest.Keyspace(t), context.Background()
	resetSegmentRunners(t)
	shortSleeps(t)
	shortLeads(t, 50*time.Millisecond, time.Minute)
	ctx := newTestContext(t)
	store := onCassandra(t, ctx, keyspace)
	segmentsStubRing(t, ctx, 0, node)
	p := testFactory(t, ctx).Proxy(node)
	runID := make(chan core.UUID, 1)
	var repairs sync.WaitGroup
	t.Cleanup(repairs.Wait)
	var triggered atomic.Int32
	p.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType, _ []string,
		h management.RepairStatusHandler, _ []core.RingRange, _ int) (int, error) {
		no := int(triggered.Add(1))
		repairs.Go(func() {
			awaitRepairNo(h, no)
			h.Handle(no, progress(management.ProgressEventStart), "", p)
			if no == 1 {
				segs, err := store.RepairSegmentDao().GetSegmentsWithState(bg, <-runID, core.SegmentStateRunning)
				if err != nil || len(segs) != 1 {
					t.Errorf("RUNNING segments = %v, %v; want 1", segs, err)
				} else if !store.ReleaseRunningRepairsForNodes(segs[0].RunID, segs[0].ID, []string{node}) {
					t.Error("the locks were not there to lose")
				}
				return // this repair hangs
			}
			h.Handle(no, progress(management.ProgressEventSuccess), "", p)
			h.Handle(no, progress(management.ProgressEventComplete), "", p)
		})
		return no, nil
	}
	m := newRepairManagerForTest(t, ctx, 20*time.Millisecond)
	run := renewalRun(t, ctx, node)
	runID <- run.ID
	if err := m.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}

	testutil.Eventually(t, func() bool {
		if err := m.AbortOrphanedSegments(bg); err != nil {
			t.Fatalf("AbortOrphanedSegments: %v", err)
		}
		return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone
	}, 30*time.Second, "the run did not finish")
	if n := p.CallCount("CancelAllRepairs"); n != 1 || triggered.Load() != 2 {
		t.Errorf("%d repairs, %d times cancelled; want 2, 1", triggered.Load(), n)
	}
}

// One of two instances can't renew its locks. It cancels its repair before the other repairs the
// segment: they never repair the node at once.
func TestRepairManager_failedRenewalsDoNotOverlapGoExtra(t *testing.T) {
	const node = "127.0.0.1"
	keyspace, bg := cassandratest.Keyspace(t), context.Background()
	resetSegmentRunners(t)
	shortSleeps(t)
	shortLeads(t, 50*time.Millisecond, 2*time.Second)
	watch := &replicaWatch{busy: map[string]string{}, repairs: map[string][]string{}}
	var repairs sync.WaitGroup
	t.Cleanup(repairs.Wait)
	var instances [2]*AppContext
	var managers [2]*RepairManager
	var failing *renewalFailingStorage
	for i := range instances {
		ctx := newTestContext(t)
		store := onCassandra(t, ctx, keyspace)
		if i == 0 {
			failing = &renewalFailingStorage{Storage: store}
			ctx.Storage = failing
		}
		ctx.IsDistributed.Store(true)
		segmentsStubRing(t, ctx, 0, node)
		p := testFactory(t, ctx).Proxy(node)
		p.CancelAllRepairsFn = func(context.Context) { watch.end([]string{node}) }
		p.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType, _ []string,
			h management.RepairStatusHandler, ranges []core.RingRange, _ int) (int, error) {
			watch.start([]string{"a", "b"}[i], ranges[0].String(), []string{node})
			repairs.Go(func() {
				awaitRepairNo(h, 1)
				h.Handle(1, progress(management.ProgressEventStart), "", p)
				if i == 0 {
					failing.down.Store(true)
					return // this repair goes on until it is cancelled
				}
				watch.end([]string{node})
				h.Handle(1, progress(management.ProgressEventSuccess), "", p)
				h.Handle(1, progress(management.ProgressEventComplete), "", p)
			})
			return 1, nil
		}
		instances[i], managers[i] = ctx, newRepairManagerForTest(t, ctx, 20*time.Millisecond)
	}
	run := renewalRun(t, instances[0], node)
	if err := managers[0].ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, failing.down.Load, 20*time.Second, "a did not start the repair")

	testutil.Eventually(t, func() bool {
		if err := managers[1].ResumeRunningRepairRuns(bg); err != nil {
			t.Fatalf("ResumeRunningRepairRuns: %v", err)
		}
		return segmentsRunState(t, instances[1], run.ID).RunState == core.RunStateDone || testFactory(t, instances[0]).Proxy(node).CallCount("TriggerRepair") > 1
	}, 30*time.Second, "the segment was not repaired again")
	watch.mu.Lock()
	defer watch.mu.Unlock()
	if len(watch.overlaps) > 0 {
		t.Errorf("node in two repairs at once: %v", watch.overlaps)
	}
	if n := testFactory(t, instances[0]).Proxy(node).CallCount("CancelAllRepairs"); n == 0 {
		t.Error("a did not cancel its repair")
	}
}
