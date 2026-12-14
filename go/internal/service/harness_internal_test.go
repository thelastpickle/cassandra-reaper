package service

import (
	"context"
	"math/big"
	"runtime"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

func TestNewTestContext_wiring(t *testing.T) {
	ctx := newTestContext(t)
	if ctx.Config == nil || ctx.Storage == nil || ctx.ManagementConnectionFactory == nil ||
		ctx.ClusterFacade == nil || ctx.Metrics == nil || ctx.Clock == nil {
		t.Fatalf("unset field in %+v", ctx)
	}
	if !ctx.IsRunning.Load() {
		t.Error("IsRunning = false")
	}
	if ctx.Config.RepairRunThreadCount != 15 {
		t.Error("Config is not enginetest.TestConfig()")
	}
	clock := testClock(t, ctx)
	if !clock.Now().Equal(enginetest.FixedNow) {
		t.Errorf("clock = %v, want %v", clock.Now(), enginetest.FixedNow)
	}
	if testFacade(t, ctx).Real == nil {
		t.Error("facade has no Real")
	}
	testMetrics(t, ctx).Counter("x").Inc()
	if testMetrics(t, ctx).CounterValue("x") != 1 {
		t.Error("metrics registry not recording")
	}

	// Storage is usable.
	c := enginetest.AddCluster(t, ctx.Storage, "test_cluster")
	u := enginetest.AddRepairUnit(t, ctx.Storage, c, "ks")
	if _, segs := enginetest.AddRunWithSegments(t, ctx.Storage, u, 2); len(segs) != 2 {
		t.Fatal("storage not usable")
	}
}

func TestNewTestContext_facadeSpiesOnFakeProxiesWithSyncClusterState(t *testing.T) {
	ctx := newTestContext(t)
	c := enginetest.AddCluster(t, ctx.Storage, "test_cluster")
	testFactory(t, ctx).Proxy("127.0.0.1").GetTokensFn = func(context.Context) []*big.Int {
		return []*big.Int{big.NewInt(1)}
	}
	toks, err := ctx.ClusterFacade.GetTokens(context.Background(), c)
	if err != nil || len(toks) != 1 {
		t.Fatalf("GetTokens = %v, %v", toks, err)
	}
	// markClusterActive ran synchronously: lastContact is today on the fake clock (local date).
	got, err := ctx.Storage.ClusterDao().GetCluster(context.Background(), c.Name)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastContact.IsZero() || got.State != core.ClusterStateActive {
		t.Fatalf("cluster after connect = %+v; want lastContact set synchronously", got)
	}
}

// Review Focus 5: no goroutine outlives the context's cleanup.
func TestNewTestContext_noGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Run("group", func(t *testing.T) {
		for range 50 {
			t.Run("ctx", func(t *testing.T) {
				t.Parallel()
				ctx := newTestContext(t)
				enginetest.AddCluster(t, ctx.Storage, "c")
			})
		}
	})
	testutil.Eventually(t, func() bool { return runtime.NumGoroutine() <= before }, 5*time.Second,
		"goroutines: %d before, %d after", before, runtime.NumGoroutine())
}
