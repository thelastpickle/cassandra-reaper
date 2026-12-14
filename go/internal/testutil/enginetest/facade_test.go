package enginetest

import (
	"context"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

var facadeCluster = core.Cluster{Name: "c", SeedHosts: []string{"127.0.0.1"}}

func seg(t *testing.T, start, end int64) core.Segment {
	t.Helper()
	s, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(start), big.NewInt(end))).Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// realFacade returns a real ClusterFacade over factory and an in-memory store, with synchronous
// cluster-state updates.
func realFacade(t *testing.T, factory management.ConnectionFactory) *management.ClusterFacade {
	t.Helper()
	s, err := storage.NewStorage("", storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	f := management.NewClusterFacade(management.ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll},
		factory, s.ClusterDao(), testutil.NewFakeClock(FixedNow))
	f.SetAsync(func(fn func()) { fn() })
	return f
}

func TestFakeClusterFacade_mockModeAnswersZeroValuesAndRecords(t *testing.T) {
	ctx := context.Background()
	f := &FakeClusterFacade{}
	if p, err := f.Connect(ctx, facadeCluster); p != nil || err != nil {
		t.Fatalf("Connect = %v, %v", p, err)
	}
	if got := f.TokenRangeToEndpoint(ctx, facadeCluster, "ks", seg(t, 0, 10)); got != nil {
		t.Fatalf("TokenRangeToEndpoint = %v", got)
	}
	if f.NodeIsDirectlyAccessible("dc1", "h") {
		t.Fatal("NodeIsDirectlyAccessible = true")
	}
	first := f.SnitchInfo()
	if first == nil || f.SnitchInfo() != first {
		t.Fatal("SnitchInfo is not one owned value")
	}
	f.ClearCaches()
	calls := f.Calls("TokenRangeToEndpoint")
	if len(calls) != 1 || calls[0].Args[1] != "ks" {
		t.Fatalf("Calls(TokenRangeToEndpoint) = %+v", calls)
	}
	if f.CallCount("Connect") != 1 || f.CallCount("ClearCaches") != 1 || f.CallCount("GetTokens") != 0 {
		t.Fatal("call counts wrong")
	}
}

func TestFakeClusterFacade_spyModeDelegatesToReal(t *testing.T) {
	ctx := context.Background()
	factory := NewFakeConnectionFactory()
	factory.Proxy("127.0.0.1").GetTokensFn = func(context.Context) []*big.Int { return []*big.Int{big.NewInt(5)} }
	f := &FakeClusterFacade{Real: realFacade(t, factory)}
	toks, err := f.GetTokens(ctx, facadeCluster)
	if err != nil || len(toks) != 1 || toks[0].Int64() != 5 {
		t.Fatalf("GetTokens = %v, %v", toks, err)
	}
	if f.SnitchInfo() != f.Real.SnitchInfo() {
		t.Fatal("SnitchInfo does not delegate to Real")
	}
	if f.CallCount("GetTokens") != 1 {
		t.Fatal("spy call not recorded")
	}
}

func TestFakeClusterFacade_overrideWinsOverReal(t *testing.T) {
	ctx := context.Background()
	f := &FakeClusterFacade{Real: realFacade(t, NewFakeConnectionFactory())}
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "4.1.0", nil }
	if v, err := f.GetCassandraVersion(ctx, facadeCluster); v != "4.1.0" || err != nil {
		t.Fatalf("GetCassandraVersion = %q, %v", v, err)
	}
}

// Review Focus 2.
func TestFakeClusterFacade_spyWithOneOverride(t *testing.T) {
	ctx := context.Background()
	factory := NewFakeConnectionFactory()
	factory.Proxy("127.0.0.1").GetRangeToEndpointMapFn = func(context.Context, string) (management.RangeToEndpoints, error) {
		return ThreeNodeClusterWithIps(), nil
	}
	f := &FakeClusterFacade{Real: realFacade(t, factory)}
	f.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string {
		return []string{"stubbed"}
	}
	ring, err := f.GetRangeToEndpointMap(ctx, facadeCluster, "ks")
	if err != nil || !reflect.DeepEqual(ring, ThreeNodeClusterWithIps()) {
		t.Fatalf("GetRangeToEndpointMap = %v, %v", ring, err)
	}
	if got := f.TokenRangeToEndpoint(ctx, facadeCluster, "ks", seg(t, 0, 10)); !slices.Equal(got, []string{"stubbed"}) {
		t.Fatalf("TokenRangeToEndpoint = %v", got)
	}
}

func TestFakeClusterFacade_stubWhileInUse(t *testing.T) {
	ctx := context.Background()
	f := &FakeClusterFacade{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			_, _ = f.GetLiveNodes(ctx, facadeCluster)
		}
	}()
	f.Stub(func(f *FakeClusterFacade) {
		f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return []string{"a"}, nil }
	})
	<-done
	if n, _ := f.GetLiveNodes(ctx, facadeCluster); len(n) != 1 {
		t.Fatal("stubbed GetLiveNodesFn not used")
	}
}

// facadeMethods is every method of FakeClusterFacade that has an Fn field.
func facadeMethods(t *testing.T) []string {
	t.Helper()
	typ := reflect.TypeFor[FakeClusterFacade]()
	var names []string
	for i := range typ.NumField() {
		if n, ok := strings.CutSuffix(typ.Field(i).Name, "Fn"); ok {
			names = append(names, n)
		}
	}
	if len(names) < 30 {
		t.Fatalf("only %d Fn fields", len(names))
	}
	return names
}

// callArgs builds arguments for m: a background ctx, zero values otherwise.
func callArgs(m reflect.Value) []reflect.Value {
	args := make([]reflect.Value, m.Type().NumIn())
	for i := range args {
		in := m.Type().In(i)
		if in == reflect.TypeFor[context.Context]() {
			args[i] = reflect.ValueOf(context.Background())
		} else {
			args[i] = reflect.Zero(in)
		}
	}
	return args
}

func TestFakeClusterFacade_everyMethodInEveryMode(t *testing.T) {
	names := facadeMethods(t)
	var stubbed atomic.Int32
	modes := map[string]func() *FakeClusterFacade{
		"mock": func() *FakeClusterFacade { return &FakeClusterFacade{} },
		"spy": func() *FakeClusterFacade {
			factory := NewFakeConnectionFactory()
			factory.Fail("127.0.0.1")
			return &FakeClusterFacade{Real: realFacade(t, factory)}
		},
		"stubbed": func() *FakeClusterFacade {
			f := &FakeClusterFacade{}
			v := reflect.ValueOf(f).Elem()
			for _, n := range names {
				field := v.FieldByName(n + "Fn")
				ft := field.Type()
				field.Set(reflect.MakeFunc(ft, func([]reflect.Value) []reflect.Value {
					out := make([]reflect.Value, ft.NumOut())
					for i := range out {
						out[i] = reflect.Zero(ft.Out(i))
					}
					stubbed.Add(1)
					return out
				}))
			}
			return f
		},
	}
	for mode, build := range modes {
		t.Run(mode, func(t *testing.T) {
			f := build()
			v := reflect.ValueOf(f)
			for _, n := range names {
				m := v.MethodByName(n)
				if !m.IsValid() {
					t.Fatalf("no method %s", n)
				}
				m.Call(callArgs(m))
				if got := f.CallCount(n); got != 1 {
					t.Errorf("%s: CallCount(%s) = %d, want 1", mode, n, got)
				}
			}
			if mode == "stubbed" && int(stubbed.Load()) != len(names) {
				t.Errorf("stubs called %d times, want %d", stubbed.Load(), len(names))
			}
		})
	}
}
