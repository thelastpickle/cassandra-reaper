package service

// newTestContext is the engine tests' AppContext: Java tests build an AppContext and assign its
// fields (context.storage = new MemoryStorageFacade(); context.config = ...). It lives in package
// service, not enginetest, so engine tests reach unexported code and enginetest needn't import
// service (which would be an import cycle once service's tests import enginetest).

import (
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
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
