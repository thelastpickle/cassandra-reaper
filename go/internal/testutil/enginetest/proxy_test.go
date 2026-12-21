package enginetest

import (
	"context"
	"errors"
	"math/big"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

var (
	_ management.CassandraManagementProxy = (*FakeProxy)(nil)
	_ management.MetricsProxyProvider     = (*FakeProxy)(nil)
	_ management.MetricsProxy             = (*FakeMetricsProxy)(nil)
)

// noHandler is a handler that does nothing.
var noHandler = management.RepairStatusHandlerFunc(
	func(int, *management.ProgressEventType, string, management.CassandraManagementProxy) {})

func TestFakeProxy_defaultsAreZeroValues(t *testing.T) {
	ctx := context.Background()
	p := NewFakeProxy("10.0.0.1")
	if got := p.GetHost(); got != "10.0.0.1" {
		t.Errorf("GetHost() = %q, want the proxy's host", got)
	}
	if h, err := p.GetUntranslatedHost(ctx); h != "" || err != nil {
		t.Errorf("GetUntranslatedHost = %q, %v", h, err)
	}
	if got := p.GetTokens(ctx); got != nil {
		t.Errorf("GetTokens = %v", got)
	}
	if m, err := p.GetRangeToEndpointMap(ctx, "ks"); m != nil || err != nil {
		t.Errorf("GetRangeToEndpointMap = %v, %v", m, err)
	}
	if s, err := p.GetLocalEndpoint(ctx); s != "" || err != nil {
		t.Errorf("GetLocalEndpoint = %q, %v", s, err)
	}
	if got := p.GetEndpointToHostID(ctx); got != nil {
		t.Errorf("GetEndpointToHostID = %v", got)
	}
	if s, err := p.GetPartitioner(ctx); s != "" || err != nil {
		t.Errorf("GetPartitioner = %q, %v", s, err)
	}
	if got := p.GetClusterName(ctx); got != "" {
		t.Errorf("GetClusterName = %q", got)
	}
	if got := p.GetKeyspaces(ctx); got != nil {
		t.Errorf("GetKeyspaces = %v", got)
	}
	if got, err := p.GetTablesForKeyspace(ctx, "ks"); got != nil || err != nil {
		t.Errorf("GetTablesForKeyspace = %v, %v", got, err)
	}
	if got, err := p.ListTablesByKeyspace(ctx); got != nil || err != nil {
		t.Errorf("ListTablesByKeyspace = %v, %v", got, err)
	}
	if got := p.GetCassandraVersion(ctx); got != "" {
		t.Errorf("GetCassandraVersion = %q", got)
	}
	if got, err := p.GetLiveNodes(ctx); got != nil || err != nil {
		t.Errorf("GetLiveNodes = %v, %v", got, err)
	}
	if got, err := p.GetNodesStatus(ctx); !reflect.ValueOf(got).IsZero() || err != nil {
		t.Errorf("GetNodesStatus = %v, %v", got, err)
	}
	if got, err := p.GetDatacenter(ctx, "h"); got != "" || err != nil {
		t.Errorf("GetDatacenter = %q, %v", got, err)
	}
	if got := p.GetTokenToEndpointMap(ctx); got != nil {
		t.Errorf("GetTokenToEndpointMap = %v", got)
	}
	if got, err := p.GetPendingCompactions(ctx); got != 0 || err != nil {
		t.Errorf("GetPendingCompactions = %v, %v", got, err)
	}
	if got := p.GetCompactions(ctx); got != nil {
		t.Errorf("GetCompactions = %v", got)
	}
	if got, err := p.IsRepairRunning(ctx); got || err != nil {
		t.Errorf("IsRepairRunning = %v, %v", got, err)
	}
	p.CancelAllRepairs(ctx)
	if got := p.CallCount("CancelAllRepairs"); got != 1 {
		t.Errorf("CallCount(CancelAllRepairs) = %d, want 1", got)
	}
	mp := p.MetricsProxy(core.Node{Hostname: "10.0.0.1"})
	if got, err := mp.CollectPercentRepairedMetrics(ctx, "ks"); got != nil || err != nil {
		t.Errorf("default metrics proxy CollectPercentRepairedMetrics = %v, %v", got, err)
	}
	if got, err := mp.CollectTpPendingTasks(ctx); got != nil || err != nil {
		t.Errorf("default metrics proxy CollectTpPendingTasks = %v, %v", got, err)
	}
}

func TestFakeProxy_fnIsUsedAndCallRecordedWithArgs(t *testing.T) {
	ctx := context.Background()
	p := NewFakeProxy("h1")
	boom := errors.New("boom")
	p.GetTokensFn = func(context.Context) []*big.Int { return []*big.Int{big.NewInt(7)} }
	p.GetDatacenterFn = func(_ context.Context, host string) (string, error) {
		if host == "bad" {
			return "", boom
		}
		return "dc-" + host, nil
	}
	p.GetHostFn = func() string { return "translated" }

	if got := p.GetTokens(ctx); len(got) != 1 || got[0].Int64() != 7 {
		t.Fatalf("GetTokens = %v", got)
	}
	if dc, _ := p.GetDatacenter(ctx, "a"); dc != "dc-a" {
		t.Fatalf("GetDatacenter(a) = %q", dc)
	}
	if _, err := p.GetDatacenter(ctx, "bad"); err != boom { //nolint:errorlint // the fake must return the hook's own error
		t.Fatalf("GetDatacenter(bad) err = %v", err)
	}
	if got := p.GetHost(); got != "translated" {
		t.Fatalf("GetHost() = %q", got)
	}
	calls := p.Calls("GetDatacenter")
	if len(calls) != 2 || calls[0].Args[0] != "a" || calls[1].Args[0] != "bad" {
		t.Fatalf("Calls(GetDatacenter) = %+v", calls)
	}
	if got := p.CallCount("GetTokens"); got != 1 {
		t.Fatalf("CallCount(GetTokens) = %d", got)
	}
	if got := p.CallCount("GetKeyspaces"); got != 0 {
		t.Fatalf("CallCount(GetKeyspaces) = %d", got)
	}
}

func TestFakeProxy_stubChangesAnswersSafelyWhileInUse(t *testing.T) {
	ctx := context.Background()
	p := NewFakeProxy("h1")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 100 {
			_ = p.GetClusterName(ctx)
		}
	}()
	p.Stub(func(p *FakeProxy) { p.GetClusterNameFn = func(context.Context) string { return "c" } })
	wg.Wait()
	if got := p.GetClusterName(ctx); got != "c" {
		t.Fatalf("GetClusterName = %q", got)
	}
}

func TestFakeProxy_everyMethodIsRecorded(t *testing.T) {
	ctx := context.Background()
	p := NewFakeProxy("h")
	p.GetHost()
	_, _ = p.GetUntranslatedHost(ctx)
	p.GetTokens(ctx)
	_, _ = p.GetRangeToEndpointMap(ctx, "ks")
	_, _ = p.GetLocalEndpoint(ctx)
	p.GetEndpointToHostID(ctx)
	_, _ = p.GetPartitioner(ctx)
	p.GetClusterName(ctx)
	p.GetKeyspaces(ctx)
	_, _ = p.GetTablesForKeyspace(ctx, "ks")
	_, _ = p.ListTablesByKeyspace(ctx)
	p.GetCassandraVersion(ctx)
	_, _ = p.GetLiveNodes(ctx)
	_, _ = p.GetNodesStatus(ctx)
	_, _ = p.GetDatacenter(ctx, "h")
	p.GetTokenToEndpointMap(ctx)
	_, _ = p.GetPendingCompactions(ctx)
	p.GetCompactions(ctx)
	_, _ = p.IsRepairRunning(ctx)
	p.CancelAllRepairs(ctx)
	_ = p.ClearSnapshot(ctx, "snap", "ks")
	_, _ = p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil, noHandler, nil, 1)
	p.RemoveRepairStatusHandler(1)
	p.MetricsProxy(core.Node{})
	for _, m := range []string{"GetHost", "GetUntranslatedHost", "GetTokens", "GetRangeToEndpointMap",
		"GetLocalEndpoint", "GetEndpointToHostID", "GetPartitioner", "GetClusterName", "GetKeyspaces",
		"GetTablesForKeyspace", "ListTablesByKeyspace", "GetCassandraVersion", "GetLiveNodes",
		"GetNodesStatus", "GetDatacenter", "GetTokenToEndpointMap", "GetPendingCompactions",
		"GetCompactions", "IsRepairRunning", "CancelAllRepairs", "ClearSnapshot", "TriggerRepair",
		"RemoveRepairStatusHandler", "MetricsProxy"} {
		if p.CallCount(m) != 1 {
			t.Errorf("CallCount(%s) = %d, want 1", m, p.CallCount(m))
		}
	}
}

func TestFakeProxy_everyFnIsUsed(t *testing.T) {
	ctx := context.Background()
	p := NewFakeProxy("h")
	boom := errors.New("boom")
	p.GetUntranslatedHostFn = func(context.Context) (string, error) { return "u", boom }
	p.GetRangeToEndpointMapFn = func(context.Context, string) (management.RangeToEndpoints, error) {
		return ThreeNodeCluster(), nil
	}
	p.GetLocalEndpointFn = func(context.Context) (string, error) { return "le", nil }
	p.GetEndpointToHostIDFn = func(context.Context) map[string]string { return ThreeNodeClusterEndpoint() }
	p.GetPartitionerFn = func(context.Context) (string, error) { return "part", nil }
	p.GetKeyspacesFn = func(context.Context) []string { return []string{"ks"} }
	p.GetTablesForKeyspaceFn = func(context.Context, string) ([]core.Table, error) {
		return []core.Table{{Name: "t"}}, nil
	}
	p.ListTablesByKeyspaceFn = func(context.Context) (map[string][]string, error) {
		return map[string][]string{"ks": {"t"}}, nil
	}
	p.GetCassandraVersionFn = func(context.Context) string { return "4.1" }
	p.GetLiveNodesFn = func(context.Context) ([]string, error) { return []string{"h"}, nil }
	p.GetNodesStatusFn = func(context.Context) (view.NodesStatus, error) { return view.NodesStatus{}, boom }
	p.GetTokenToEndpointMapFn = func(context.Context) map[string]string { return map[string]string{"1": "h"} }
	p.GetPendingCompactionsFn = func(context.Context) (int, error) { return 3, nil }
	p.GetCompactionsFn = func(context.Context) []map[string]string { return []map[string]string{{"a": "b"}} }
	p.IsRepairRunningFn = func(context.Context) (bool, error) { return true, nil }
	var cancelled atomic.Bool
	p.CancelAllRepairsFn = func(context.Context) { cancelled.Store(true) }
	p.ClearSnapshotFn = func(_ context.Context, name string, keyspaces ...string) error {
		if name != "snap" || len(keyspaces) != 1 || keyspaces[0] != "ks" {
			t.Errorf("ClearSnapshotFn(%q, %q)", name, keyspaces)
		}
		return boom
	}
	var removed atomic.Int32
	p.RemoveRepairStatusHandlerFn = func(n int) { removed.Store(int32(n)) }
	mp := &FakeMetricsProxy{
		CollectTpPendingTasksFn: func(context.Context) ([]management.GenericMetric, error) {
			return []management.GenericMetric{{MetricName: "p"}}, nil
		},
		CollectPercentRepairedMetricsFn: func(context.Context, string) ([]management.GenericMetric, error) {
			return []management.GenericMetric{{MetricName: "r"}}, nil
		},
	}
	p.MetricsProxyFn = func(core.Node) management.MetricsProxy { return mp }

	if u, err := p.GetUntranslatedHost(ctx); u != "u" || err != boom { //nolint:errorlint // the fake must return the hook's own error
		t.Error("GetUntranslatedHostFn not used")
	}
	if m, _ := p.GetRangeToEndpointMap(ctx, "ks"); len(m) != 3 {
		t.Error("GetRangeToEndpointMapFn not used")
	}
	if s, _ := p.GetLocalEndpoint(ctx); s != "le" {
		t.Error("GetLocalEndpointFn not used")
	}
	if len(p.GetEndpointToHostID(ctx)) != 3 {
		t.Error("GetEndpointToHostIDFn not used")
	}
	if s, _ := p.GetPartitioner(ctx); s != "part" {
		t.Error("GetPartitionerFn not used")
	}
	if len(p.GetKeyspaces(ctx)) != 1 {
		t.Error("GetKeyspacesFn not used")
	}
	if ts, _ := p.GetTablesForKeyspace(ctx, "ks"); len(ts) != 1 {
		t.Error("GetTablesForKeyspaceFn not used")
	}
	if m, _ := p.ListTablesByKeyspace(ctx); len(m) != 1 {
		t.Error("ListTablesByKeyspaceFn not used")
	}
	if p.GetCassandraVersion(ctx) != "4.1" {
		t.Error("GetCassandraVersionFn not used")
	}
	if n, _ := p.GetLiveNodes(ctx); len(n) != 1 {
		t.Error("GetLiveNodesFn not used")
	}
	if _, err := p.GetNodesStatus(ctx); err != boom { //nolint:errorlint // the fake must return the hook's own error
		t.Error("GetNodesStatusFn not used")
	}
	if len(p.GetTokenToEndpointMap(ctx)) != 1 {
		t.Error("GetTokenToEndpointMapFn not used")
	}
	if n, _ := p.GetPendingCompactions(ctx); n != 3 {
		t.Error("GetPendingCompactionsFn not used")
	}
	if len(p.GetCompactions(ctx)) != 1 {
		t.Error("GetCompactionsFn not used")
	}
	if r, _ := p.IsRepairRunning(ctx); !r {
		t.Error("IsRepairRunningFn not used")
	}
	p.CancelAllRepairs(ctx)
	if !cancelled.Load() {
		t.Error("CancelAllRepairsFn not used")
	}
	if err := p.ClearSnapshot(ctx, "snap", "ks"); err != boom { //nolint:errorlint // the fake must return the hook's own error
		t.Error("ClearSnapshotFn not used")
	}
	p.RemoveRepairStatusHandler(9)
	if removed.Load() != 9 {
		t.Error("RemoveRepairStatusHandlerFn not used")
	}
	got := p.MetricsProxy(core.Node{})
	if m, _ := got.CollectTpPendingTasks(ctx); len(m) != 1 || m[0].MetricName != "p" {
		t.Error("CollectTpPendingTasksFn not used")
	}
	if m, _ := got.CollectPercentRepairedMetrics(ctx, "ks"); len(m) != 1 || m[0].MetricName != "r" {
		t.Error("CollectPercentRepairedMetricsFn not used")
	}
}

func TestFakeProxy_triggerRepairNumbersAndCapturesHandler(t *testing.T) {
	ctx := context.Background()
	p := NewFakeProxy("h1")
	tokens := []core.RingRange{core.NewRingRange(big.NewInt(0), big.NewInt(10))}
	n1, err := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, []string{"t"},
		core.RepairTypeSubrangeFull, []string{"dc1"}, noHandler, tokens, 2)
	if err != nil || n1 != 1 {
		t.Fatalf("first TriggerRepair = %d, %v; want 1, nil", n1, err)
	}
	n2, _ := p.TriggerRepair(ctx, "ks", core.RepairParallelismParallel, nil, core.RepairTypeSubrangeFull, nil, noHandler, nil, 1)
	if n2 != 2 {
		t.Fatalf("second TriggerRepair = %d, want 2", n2)
	}
	if p.Handler(1) == nil || p.Handler(2) == nil {
		t.Fatal("handlers not captured")
	}
	if p.Handler(3) != nil {
		t.Fatal("Handler(3) is not nil")
	}
	args := p.Calls("TriggerRepair")[0].Args
	if args[0] != "ks" || args[1] != core.RepairParallelismParallel || !reflect.DeepEqual(args[2], []string{"t"}) ||
		args[3] != core.RepairTypeSubrangeFull || !reflect.DeepEqual(args[4], []string{"dc1"}) ||
		!reflect.DeepEqual(args[6], tokens) || args[7] != 2 {
		t.Fatalf("TriggerRepair args = %v", args)
	}
	if NewFakeProxy("other").mustTrigger(t) != 1 {
		t.Fatal("numbering is not per proxy")
	}
}

func (p *FakeProxy) mustTrigger(t *testing.T) int {
	t.Helper()
	n, err := p.TriggerRepair(context.Background(), "ks", core.RepairParallelismParallel, nil,
		core.RepairTypeSubrangeFull, nil, noHandler, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestFakeProxy_triggerRepairFnCapturesHandlerUnderItsNumber(t *testing.T) {
	p := NewFakeProxy("h1")
	p.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		return 42, nil
	}
	if n := p.mustTrigger(t); n != 42 {
		t.Fatalf("TriggerRepair = %d, want 42", n)
	}
	if p.Handler(42) == nil {
		t.Fatal("handler not captured under 42")
	}
	boom := errors.New("boom")
	p.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		return 0, boom
	}
	if _, err := p.TriggerRepair(context.Background(), "ks", 0, nil, 0, nil, noHandler, nil, 1); err != boom { //nolint:errorlint // the fake must return the hook's own error
		t.Fatalf("err = %v", err)
	}
	if p.Handler(0) != nil {
		t.Fatal("a failed trigger captured its handler")
	}
}

func TestFakeProxy_notifyDeliversToHandler(t *testing.T) {
	p := NewFakeProxy("h1")
	type got struct {
		n        int
		progress management.ProgressEventType
		msg      string
		proxy    management.CassandraManagementProxy
	}
	var seen []got
	h := management.RepairStatusHandlerFunc(func(n int, progress *management.ProgressEventType, msg string, proxy management.CassandraManagementProxy) {
		seen = append(seen, got{n, *progress, msg, proxy})
	})
	n, _ := p.TriggerRepair(context.Background(), "ks", 0, nil, 0, nil, h, nil, 1)
	p.Notify(n, management.ProgressEventComplete, "done")
	if len(seen) != 1 || seen[0] != (got{n, management.ProgressEventComplete, "done", p}) {
		t.Fatalf("handler saw %+v", seen)
	}
	if c := p.Calls("Notify"); len(c) != 1 || c[0].Args[0] != n || c[0].Args[1] != management.ProgressEventComplete || c[0].Args[2] != "done" {
		t.Fatalf("Calls(Notify) = %+v", c)
	}
}

func TestFakeProxy_removedHandlerIsNotNotified(t *testing.T) {
	p := NewFakeProxy("h1")
	var calls atomic.Int32
	h := management.RepairStatusHandlerFunc(func(int, *management.ProgressEventType, string, management.CassandraManagementProxy) {
		calls.Add(1)
	})
	n, _ := p.TriggerRepair(context.Background(), "ks", 0, nil, 0, nil, h, nil, 1)
	p.RemoveRepairStatusHandler(n)
	p.Notify(n, management.ProgressEventComplete, "late")
	if calls.Load() != 0 {
		t.Fatal("removed handler was called")
	}
	if p.Handler(n) != nil {
		t.Fatal("Handler still returns the removed handler")
	}
	if p.CallCount("Notify") != 1 {
		t.Fatal("no-op Notify not recorded")
	}
}

// Review Focus 1: notifications from many goroutines while the handler removes itself.
func TestFakeProxy_concurrentNotifyWhileHandlerRemovesItself(t *testing.T) {
	p := NewFakeProxy("h1")
	var calls atomic.Int32
	var n int
	h := management.RepairStatusHandlerFunc(func(repairNo int, progress *management.ProgressEventType, _ string, proxy management.CassandraManagementProxy) {
		calls.Add(1)
		if *progress == management.ProgressEventComplete {
			proxy.RemoveRepairStatusHandler(repairNo)
		}
	})
	n, _ = p.TriggerRepair(context.Background(), "ks", 0, nil, 0, nil, h, nil, 1)
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ev := management.ProgressEventProgress
			if i%3 == 0 {
				ev = management.ProgressEventComplete
			}
			p.Notify(n, ev, "m")
		}()
	}
	wg.Wait()
	if p.Handler(n) != nil {
		t.Fatal("handler not removed")
	}
	before := calls.Load()
	p.Notify(n, management.ProgressEventProgress, "after")
	if calls.Load() != before {
		t.Fatal("removed handler was called after removal")
	}
	if p.CallCount("Notify") != 11 {
		t.Fatalf("CallCount(Notify) = %d, want 11", p.CallCount("Notify"))
	}
}
