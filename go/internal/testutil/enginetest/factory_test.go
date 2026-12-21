package enginetest

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

var _ management.ConnectionFactory = (*FakeConnectionFactory)(nil)

func nodes(hosts ...string) []core.Node {
	out := make([]core.Node, len(hosts))
	for i, h := range hosts {
		out[i] = core.Node{ClusterName: "c", Hostname: h}
	}
	return out
}

func TestFakeConnectionFactory_proxyIsGetOrCreate(t *testing.T) {
	f := NewFakeConnectionFactory()
	a := f.Proxy("a")
	if a == nil || a.Host != "a" || f.Proxy("a") != a {
		t.Fatal("Proxy(a) does not return one proxy for a")
	}
	got, err := f.ConnectAny(context.Background(), nodes("a"))
	if err != nil || got != a {
		t.Fatalf("ConnectAny(a) = %v, %v; want Proxy(a)", got, err)
	}
}

func TestFakeConnectionFactory_connectAnyTriesNodesInOrder(t *testing.T) {
	f := NewFakeConnectionFactory()
	got, err := f.ConnectAny(context.Background(), nodes("b", "a"))
	if err != nil || got != f.Proxy("b") {
		t.Fatalf("ConnectAny(b, a) = %v, %v; want b's proxy", got, err)
	}
}

// Review Focus 3.
func TestFakeConnectionFactory_failAndHeal(t *testing.T) {
	ctx := context.Background()
	f := NewFakeConnectionFactory()
	f.Fail("a")
	got, err := f.ConnectAny(ctx, nodes("a", "b"))
	if err != nil || got != f.Proxy("b") {
		t.Fatalf("with a failed, ConnectAny(a, b) = %v, %v; want b", got, err)
	}
	f.Heal("a")
	got, err = f.ConnectAny(ctx, nodes("a", "b"))
	if err != nil || got != f.Proxy("a") {
		t.Fatalf("after Heal(a), ConnectAny(a, b) = %v, %v; want a", got, err)
	}
	f.Fail("a", "b")
	got, err = f.ConnectAny(ctx, nodes("a", "b"))
	if err == nil || got != nil || err.Error() != "no host could be reached through HTTP" {
		t.Fatalf("all failed: ConnectAny = %v, %v", got, err)
	}
}

func TestFakeConnectionFactory_noNodes(t *testing.T) {
	f := NewFakeConnectionFactory()
	if _, err := f.ConnectAny(context.Background(), nil); err == nil || err.Error() != "no hosts provided to connectAny" {
		t.Fatalf("ConnectAny(nil) err = %v", err)
	}
}

func TestFakeConnectionFactory_canceledContext(t *testing.T) {
	f := NewFakeConnectionFactory()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.ConnectAny(ctx, nodes("a")); err != context.Canceled { //nolint:errorlint // the fake returns ctx.Err() itself
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestFakeConnectionFactory_recordsConnectAnyAndCounts(t *testing.T) {
	ctx := context.Background()
	f := NewFakeConnectionFactory()
	f.Fail("a")
	_, _ = f.ConnectAny(ctx, nodes("a", "b"))
	calls := f.Calls("ConnectAny")
	if len(calls) != 1 || !reflect.DeepEqual(calls[0].Args[0], nodes("a", "b")) {
		t.Fatalf("Calls(ConnectAny) = %+v", calls)
	}
	if f.CallCount("ConnectAny") != 1 {
		t.Fatal("CallCount(ConnectAny) != 1")
	}
	c := f.GetHostConnectionCounters()
	if c == nil || c != f.GetHostConnectionCounters() {
		t.Fatal("GetHostConnectionCounters is not one shared value")
	}
	if c.GetSuccessfulConnections("a") != -1 || c.GetSuccessfulConnections("b") != 1 {
		t.Fatalf("counters a=%d b=%d, want -1 and 1",
			c.GetSuccessfulConnections("a"), c.GetSuccessfulConnections("b"))
	}
}

func TestFakeConnectionFactory_accessibleDatacenters(t *testing.T) {
	f := NewFakeConnectionFactory()
	if got := f.GetAccessibleDatacenters(); len(got) != 0 {
		t.Fatalf("default = %v", got)
	}
	f.AccessibleDatacenters = []string{"dc2", "dc1"}
	got := f.GetAccessibleDatacenters()
	if !slices.Equal(got, []string{"dc1", "dc2"}) {
		t.Fatalf("GetAccessibleDatacenters = %v, want sorted", got)
	}
	got[0] = "x"
	if f.AccessibleDatacenters[0] == "x" || f.AccessibleDatacenters[1] == "x" {
		t.Fatal("GetAccessibleDatacenters returned the field itself")
	}
}

func TestFakeConnectionFactory_concurrentUse(t *testing.T) {
	ctx := context.Background()
	f := NewFakeConnectionFactory()
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				f.Fail("a")
			} else {
				f.Heal("a")
			}
			_, _ = f.ConnectAny(ctx, nodes("a", "b"))
			_ = f.Proxy("c")
		}()
	}
	wg.Wait()
	if f.CallCount("ConnectAny") != 10 {
		t.Fatalf("CallCount = %d", f.CallCount("ConnectAny"))
	}
}
