package service

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// One endpoint is enough for a segment count.
func TestComputeGlobalSegmentCount_singleEndpointGoExtra(t *testing.T) {
	got, err := computeGlobalSegmentCount(7, map[string][]core.RingRange{
		"127.0.0.1": {core.NewRingRange(big.NewInt(0), big.NewInt(100))},
	})
	if err != nil || got != 7 {
		t.Errorf("computeGlobalSegmentCount = %d, %v; want 7", got, err)
	}
}

// The replicas lookup tries twice, and tells about the first failure only.
func TestRepairRunService_getDCsByNodeRetryGoExtra(t *testing.T) {
	cases := []struct {
		name       string
		failures   int32
		wantErr    bool
		wantWarns  int
		wantLogged string
	}{
		{"first attempt fails", 1, false, 1, "Attempt 1 of 2"},
		{"both attempts fail", 1000, true, 1, "Attempt 1 of 2"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			logs := repairRunnerLogs(t)
			_, f, s := newRunServiceTest(t)
			cluster := runServiceCluster(t)
			proxy := stubRing(f, nil, nil)
			var calls atomic.Int32
			proxy.GetDatacenterFn = func(context.Context, string) (string, error) {
				// An attempt stops at its first failing node.
				if calls.Add(1) <= c.failures {
					return "", errors.New("fail")
				}
				return "dc1", nil
			}
			r := rr(t, "1", "2")
			segment, err := core.NewSegmentBuilder().WithBaseRange(r).WithTokenRange(r).Build()
			if err != nil {
				t.Fatal(err)
			}
			unit := buildUnit(t, full(unitBuilder(cluster, "reaper", 1)))

			got, err := s.getDCsByNodeForRepairSegment(context.Background(), cluster, segment, "reaper", unit)

			if (err != nil) != c.wantErr {
				t.Fatalf("err = %v, want error %v", err, c.wantErr)
			}
			if !c.wantErr && len(got) != 3 {
				t.Errorf("replicas = %v, want 3", got)
			}
			if n := strings.Count(logs.String(), "Failed getting replicas for token range"); n != c.wantWarns {
				t.Errorf("warnings = %d, want %d:\n%s", n, c.wantWarns, logs)
			}
			if !strings.Contains(logs.String(), c.wantLogged) {
				t.Errorf("log lacks %q:\n%s", c.wantLogged, logs)
			}
		})
	}
}
