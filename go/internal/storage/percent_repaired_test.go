package storage

import (
	"reflect"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func TestPercentRepairedStore(t *testing.T) {
	var p PercentRepairedStore
	sched, other := core.NewTimeUUID(), core.NewTimeUUID()
	b := core.PercentRepairedMetric{Cluster: "c", Node: "nodeB", RepairScheduleID: sched, KeyspaceName: "ks", TableName: "t", PercentRepaired: 20}
	a := core.PercentRepairedMetric{Cluster: "c", Node: "nodeA", RepairScheduleID: sched, KeyspaceName: "ks", TableName: "t", PercentRepaired: 10}
	p.StorePercentRepairedMetric(b)
	p.StorePercentRepairedMetric(a)
	p.StorePercentRepairedMetric(core.PercentRepairedMetric{Cluster: "c", Node: "nodeA", RepairScheduleID: other, PercentRepaired: 99})
	p.StorePercentRepairedMetric(core.PercentRepairedMetric{Cluster: "d", Node: "nodeA", RepairScheduleID: sched, PercentRepaired: 98})

	if got := p.GetPercentRepairedMetrics("c", sched, 0); !reflect.DeepEqual(got, []core.PercentRepairedMetric{a, b}) {
		t.Fatalf("got %+v, want [A B]", got)
	}

	a2 := a
	a2.PercentRepaired = 55
	p.StorePercentRepairedMetric(a2)
	want := []core.PercentRepairedMetric{a2, b}
	if got := p.GetPercentRepairedMetrics("c", sched, 0); !reflect.DeepEqual(got, want) {
		t.Fatalf("after replace got %+v, want %+v", got, want)
	}
	// since is ignored, as in Java.
	if got := p.GetPercentRepairedMetrics("c", sched, 1<<62); !reflect.DeepEqual(got, want) {
		t.Fatalf("with since got %+v, want %+v", got, want)
	}
	if got := p.GetPercentRepairedMetrics("nope", sched, 0); len(got) != 0 {
		t.Fatalf("unknown cluster got %+v, want none", got)
	}
}
