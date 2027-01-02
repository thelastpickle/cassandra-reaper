package service

// newTestContext is the engine tests' AppContext: Java tests build an AppContext and assign its
// fields (context.storage = new MemoryStorageFacade(); context.config = ...). It lives in package
// service, not enginetest, so engine tests reach unexported code and enginetest needn't import
// service (which would be an import cycle once service's tests import enginetest).

import (
	"context"
	"maps"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// newTestContext returns an AppContext wired for engine tests: in-memory SQLite storage (closed
// at cleanup), a fake clock at enginetest.FixedNow shared by storage and the facade, a recording
// metrics registry, a FakeConnectionFactory, a FakeClusterFacade spying on a real facade whose
// cluster-state writes are synchronous, and enginetest.TestConfig(). Reach the fakes with
// testFactory, testFacade, testClock and testMetrics; replace any field to change the wiring.
func newTestContext(t *testing.T) *AppContext {
	t.Helper()
	clock := testutil.NewFakeClock(enginetest.FixedNow)
	store, err := storage.NewStorage("", storage.Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cfg := enginetest.TestConfig()
	factory := enginetest.NewFakeConnectionFactory()
	spied := management.NewClusterFacade(
		management.ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll},
		factory, store.ClusterDao(), clock)
	spied.SetAsync(func(fn func()) { fn() })

	ctx := NewAppContext()
	ctx.Config = cfg
	ctx.Storage = store
	ctx.ManagementConnectionFactory = factory
	ctx.ClusterFacade = &enginetest.FakeClusterFacade{Real: spied}
	ctx.Metrics = enginetest.NewMetricsRegistry()
	ctx.Clock = clock
	return ctx
}

// testStorage returns ctx's SQLite storage, which WithFaults takes.
func testStorage(t *testing.T, ctx *AppContext) *storage.Storage {
	t.Helper()
	s, ok := ctx.Storage.(*storage.Storage)
	if !ok {
		t.Fatalf("Storage is %T, not the SQLite storage", ctx.Storage)
	}
	return s
}

// testFactory returns ctx's FakeConnectionFactory.
func testFactory(t *testing.T, ctx *AppContext) *enginetest.FakeConnectionFactory {
	t.Helper()
	f, ok := ctx.ManagementConnectionFactory.(*enginetest.FakeConnectionFactory)
	if !ok {
		t.Fatalf("ManagementConnectionFactory is %T, not the fake", ctx.ManagementConnectionFactory)
	}
	return f
}

// testFacade returns ctx's FakeClusterFacade.
func testFacade(t *testing.T, ctx *AppContext) *enginetest.FakeClusterFacade {
	t.Helper()
	f, ok := ctx.ClusterFacade.(*enginetest.FakeClusterFacade)
	if !ok {
		t.Fatalf("ClusterFacade is %T, not the fake", ctx.ClusterFacade)
	}
	return f
}

// testClock returns ctx's FakeClock.
func testClock(t *testing.T, ctx *AppContext) *testutil.FakeClock {
	t.Helper()
	c, ok := ctx.Clock.(*testutil.FakeClock)
	if !ok {
		t.Fatalf("Clock is %T, not the fake", ctx.Clock)
	}
	return c
}

// testMetrics returns ctx's recording registry.
func testMetrics(t *testing.T, ctx *AppContext) *enginetest.MetricsRegistry {
	t.Helper()
	m, ok := ctx.Metrics.(*enginetest.MetricsRegistry)
	if !ok {
		t.Fatalf("Metrics is %T, not the recording registry", ctx.Metrics)
	}
	return m
}

// checkNoGoroutineLeak fails the test if, at cleanup, more goroutines run than when it was
// called, after polling for 2 s; the failure prints every goroutine's stack. Call it first, so
// its cleanup runs after every other one (storage close included).
func checkNoGoroutineLeak(t *testing.T) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > before {
			if time.Now().After(deadline) {
				buf := make([]byte, 1<<20)
				t.Fatalf("goroutine leak: %d before, %d after:\n%s", before, runtime.NumGoroutine(),
					buf[:runtime.Stack(buf, true)])
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

// resetSegmentRunners empties the SegmentRunner registry now and at cleanup: Java's
// SegmentRunnerTest.setUp (SEGMENT_RUNNERS.clear()). Tests using it must not run in parallel.
func resetSegmentRunners(t *testing.T) {
	t.Helper()
	empty := func() {
		segmentRunners.mu.Lock()
		defer segmentRunners.mu.Unlock()
		segmentRunners.m = map[core.UUID]*SegmentRunner{}
	}
	empty()
	t.Cleanup(empty)
}

// fakeDistributed is a storage that several instances share: the wrapped Store, and what the
// heart calls of storage.Distributed. Every other Distributed method panics (nil interface).
type fakeDistributed struct {
	storage.Store
	storage.Distributed
	storage.OperationsDAO

	mu         sync.Mutex
	reapers    int         // CountRunningReapers' answer
	running    []core.UUID // GetRunningReapers' answer
	purges     []string
	purgeErr   error
	heartbeats int
	saveErr    error
	countErr   error
	storeErr   error
	operations []string // cluster, type, host and JSON of each StoreOperations

	leads     map[core.UUID]bool   // the leads that an instance has: true for this one
	leadErr   error                // answer of every lead call
	leadCalls []string             // name and id of each lead call but GetLeaders
	onLeaders func()               // called before the leads or locks are listed
	onRenew   func() (bool, error) // what a renewal of the lead or the locks gives instead, unless true
}

// distribute makes ctx's storage a fakeDistributed that counts reapers instances.
func distribute(ctx *AppContext, reapers int) *fakeDistributed {
	f := &fakeDistributed{Store: ctx.Storage, reapers: reapers, leads: map[core.UUID]bool{}}
	ctx.Storage = f
	return f
}

func (f *fakeDistributed) SaveHeartbeat(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	return f.saveErr
}

func (f *fakeDistributed) CountRunningReapers(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reapers, f.countErr
}

func (f *fakeDistributed) GetRunningReapers(context.Context) ([]core.UUID, error) {
	return f.running, f.countErr
}

func (f *fakeDistributed) purge(name string) error {
	f.purges = append(f.purges, name)
	return f.purgeErr
}

func (f *fakeDistributed) PurgeMetrics(context.Context) error        { return f.purge("metrics") }
func (f *fakeDistributed) PurgeNodeOperations(context.Context) error { return f.purge("operations") }

func (f *fakeDistributed) OperationsDao() storage.OperationsDAO { return f }

func (f *fakeDistributed) StoreOperations(_ context.Context, cluster string, opType storage.OpType, host, operationsJSON string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.storeErr != nil {
		return f.storeErr
	}
	f.operations = append(f.operations, cluster+" "+string(opType)+" "+host+" "+operationsJSON)
	return nil
}

// lead records a lead call and applies it when granted holds for the lead's holder.
func (f *fakeDistributed) lead(name string, id core.UUID, granted func(mine, held bool) bool, apply func()) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leadCalls = append(f.leadCalls, name+" "+id.String())
	mine, held := f.leads[id]
	if f.leadErr != nil || !granted(mine, held) {
		return false, f.leadErr
	}
	apply()
	return true, nil
}

func (f *fakeDistributed) TakeLead(_ context.Context, id core.UUID) (bool, error) {
	return f.lead("take", id, func(_, held bool) bool { return !held }, func() { f.leads[id] = true })
}

func (f *fakeDistributed) RenewLead(_ context.Context, id core.UUID) (bool, error) {
	if f.onRenew != nil {
		if ok, err := f.onRenew(); !ok {
			return false, err
		}
	}
	return f.lead("renew", id, func(mine, _ bool) bool { return mine }, func() {})
}

func (f *fakeDistributed) ReleaseLead(_ context.Context, id core.UUID) error {
	_, err := f.lead("release", id, func(mine, _ bool) bool { return mine }, func() { delete(f.leads, id) })
	return err
}

func (f *fakeDistributed) RenewRunningRepairsForNodes(ctx context.Context, runID, segmentID core.UUID, replicas []string) (bool, error) {
	if f.onRenew != nil {
		if ok, err := f.onRenew(); !ok {
			return false, err
		}
	}
	return f.Store.RenewRunningRepairsForNodes(ctx, runID, segmentID, replicas)
}

func (f *fakeDistributed) GetLockedSegmentsForRun(ctx context.Context, runID core.UUID) ([]core.UUID, error) {
	if f.onLeaders != nil {
		f.onLeaders()
	}
	return f.Store.GetLockedSegmentsForRun(ctx, runID)
}

func (f *fakeDistributed) GetLeaders(context.Context) ([]core.UUID, error) {
	if f.onLeaders != nil {
		f.onLeaders()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Collect(maps.Keys(f.leads)), f.leadErr
}
