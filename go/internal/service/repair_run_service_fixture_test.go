package service

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/javahash"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// runServiceFixture is testdata/runservice/fixture.json's "rings" section (see its README).
type runServiceFixture struct {
	Rings []struct {
		Name            string   `json:"name"`
		Partitioner     string   `json:"partitioner"`
		Tokens          []string `json:"tokens"`
		RangeToEndpoint []struct {
			Range     []string `json:"range"`
			Endpoints []string `json:"endpoints"`
		} `json:"rangeToEndpoint"`
		Cases []struct {
			SegmentCountPerNode int    `json:"segmentCountPerNode"`
			CassandraVersion    string `json:"cassandraVersion"`
			Unit                string `json:"unit"`
			GlobalSegmentCount  int    `json:"globalSegmentCount"`
			ReplicasToRange     []struct {
				Replicas []string    `json:"replicas"`
				Ranges   [][2]string `json:"ranges"`
			} `json:"replicasToRange"`
			Segments [][][2]string `json:"segments"`
		} `json:"cases"`
		ClusterNodes []struct {
			Node  string    `json:"node"`
			Range [2]string `json:"range"`
		} `json:"clusterNodes"`
	} `json:"rings"`
}

func rangeStrings(rs []core.RingRange) [][2]string {
	out := make([][2]string, len(rs))
	for i, r := range rs {
		out[i] = [2]string{r.Start.String(), r.End.String()}
	}
	return out
}

// TestRepairRunService_javaRingFixture is the ticket's acceptance criterion: for recorded rings
// (6 nodes, 2 DCs, 16 vnodes, RF 3 and RF 2 per DC, plus a small ring), Go generates the same
// segments as Java for the same unit and settings, in the same order. It runs the Go try block
// of generateSegments and getClusterNodes over a facade that answers the Management API's
// response order, as the real facade does.
func TestRepairRunService_javaRingFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/runservice/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx runServiceFixture
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	if len(fx.Rings) != 3 {
		t.Fatalf("fixture has %d rings, want 3", len(fx.Rings))
	}

	coalesced, filtered := 0, 0
	for _, ring := range fx.Rings {
		t.Run(ring.Name, func(t *testing.T) {
			var response management.RangeToEndpoints
			for _, e := range ring.RangeToEndpoint {
				response = append(response, management.RangeEndpoints{Range: e.Range, Endpoints: e.Endpoints})
			}
			tokens := make([]*big.Int, len(ring.Tokens))
			for i, s := range ring.Tokens {
				tokens[i], _ = new(big.Int).SetString(s, 10)
			}

			_, f, s := newRunServiceTest(t)
			f.GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) { return tokens, nil }
			f.GetRangeToEndpointMapFn = func(context.Context, core.Cluster, string) (management.RangeToEndpoints, error) {
				return response, nil
			}
			cluster := runServiceCluster(t)

			for _, c := range ring.Cases {
				f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return c.CassandraVersion, nil }
				b := unitBuilder(cluster, "ks", 1)
				switch c.Unit {
				case "full":
					b = full(b)
				case "nodes":
					b = full(b).WithNodes([]string{"10.0.1.1", "10.0.2.2"})
				case "subrange-incremental":
					b = b.WithIncrementalRepair(true).WithSubrangeIncrementalRepair(true)
				default:
					t.Fatalf("unknown unit %q", c.Unit)
				}
				unit := buildUnit(t, b)
				name := func() string {
					return fmt.Sprintf("%s/%s/%s/%d per node", ring.Name, c.Unit, c.CassandraVersion, c.SegmentCountPerNode)
				}

				replicasToRange, err := buildReplicasToRangeMap(javaProxyOrder(response))
				if err != nil {
					t.Fatal(err)
				}
				if len(replicasToRange) != len(c.ReplicasToRange) {
					t.Fatalf("%s: %d replica groups, Java %d", name(), len(replicasToRange), len(c.ReplicasToRange))
				}
				for i, g := range replicasToRange {
					want := c.ReplicasToRange[i]
					if !slices.Equal(g.Replicas, want.Replicas) || !slices.Equal(rangeStrings(g.Ranges), want.Ranges) {
						t.Fatalf("%s: replica group %d = %v %v, Java %v %v", name(), i, g.Replicas, rangeStrings(g.Ranges), want.Replicas, want.Ranges)
					}
				}

				endpointToRange, err := buildEndpointToRangeMap(javaProxyOrder(response))
				if err != nil {
					t.Fatal(err)
				}
				if got, err := computeGlobalSegmentCount(c.SegmentCountPerNode, endpointToRange); err != nil || got != c.GlobalSegmentCount {
					t.Fatalf("%s: globalSegmentCount = %d (%v), Java %d", name(), got, err, c.GlobalSegmentCount)
				}

				sg := quietGenerator(t, ring.Partitioner)
				segments, _, err := s.generateTokenSegments(context.Background(), cluster, c.SegmentCountPerNode, unit, sg)
				if err != nil {
					t.Fatalf("%s: %v", name(), err)
				}
				if len(segments) != len(c.Segments) {
					t.Fatalf("%s: %d segments, Java %d", name(), len(segments), len(c.Segments))
				}
				for i, sgm := range segments {
					if !slices.Equal(rangeStrings(sgm.TokenRanges), c.Segments[i]) {
						t.Fatalf("%s: segment %d = %v, Java %v", name(), i, rangeStrings(sgm.TokenRanges), c.Segments[i])
					}
				}
				if len(c.Segments) < len(ring.RangeToEndpoint) {
					coalesced++
				}
				if c.Unit == "nodes" {
					full := 0
					for _, other := range ring.Cases {
						if other.Unit == "full" && other.SegmentCountPerNode == c.SegmentCountPerNode && other.CassandraVersion == c.CassandraVersion {
							full = len(other.Segments)
						}
					}
					if len(c.Segments) < full {
						filtered++
					}
				}
			}

			nodes, err := s.getClusterNodes(context.Background(), cluster, core.RepairUnit{KeyspaceName: "ks"})
			if err != nil {
				t.Fatal(err)
			}
			if len(nodes) != len(ring.ClusterNodes) {
				t.Fatalf("getClusterNodes: %d nodes, Java %d", len(nodes), len(ring.ClusterNodes))
			}
			for i, n := range nodes {
				want := ring.ClusterNodes[i]
				if n.Node != want.Node || rangeStrings([]core.RingRange{n.Range})[0] != want.Range {
					t.Fatalf("getClusterNodes entry %d = %s %s, Java %s %v", i, n.Node, n.Range, want.Node, want.Range)
				}
			}
		})
	}
	// The fixture must exercise coalescing (where hash order matters) and the nodes filter.
	if coalesced == 0 || filtered == 0 {
		t.Fatalf("fixture coverage: %d coalesced cases, %d filtered cases", coalesced, filtered)
	}
}

// The plan emulated only the proxy's new HashMap<>(n). On the small ring (6 ranges: 8 bins
// there, 16 in the Scylla cleanup copy) that order differs from the one Java iterates, which
// the fixture proves javaProxyOrder reproduces.
func TestJavaProxyOrder_smallRingNeedsCleanupCopyGoExtra(t *testing.T) {
	raw, err := os.ReadFile("testdata/runservice/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx runServiceFixture
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	for _, ring := range fx.Rings {
		if ring.Name != "small-one-dc-2-vnodes" {
			continue
		}
		hashes := make([]int32, len(ring.RangeToEndpoint))
		var response management.RangeToEndpoints
		for i, e := range ring.RangeToEndpoint {
			hashes[i] = javahash.ListHash(e.Range)
			response = append(response, management.RangeEndpoints{Range: e.Range, Endpoints: e.Endpoints})
		}
		proxyOnly, err := javahash.HashMapOrderWithCapacity(hashes, len(hashes))
		if err != nil {
			t.Fatal(err)
		}
		var got []int
		for _, e := range javaProxyOrder(response) {
			got = append(got, slices.IndexFunc(response, func(r management.RangeEndpoints) bool {
				return slices.Equal(r.Range, e.Range)
			}))
		}
		if slices.Equal(got, proxyOnly) {
			t.Fatalf("small ring: cleanup-copy order %v equals the proxy-only order; the fixture no longer shows the difference", got)
		}
		return
	}
	t.Fatal("small ring not in fixture")
}

// Review Focus 3: entries that list the same replicas in a different order share one group.
func TestBuildReplicasToRangeMap_unsortedEndpointsGoExtra(t *testing.T) {
	got, err := buildReplicasToRangeMap(rte(
		re("1", "2", "b", "a", "c"),
		re("2", "3", "c", "b", "a"),
		re("3", "4", "a", "b", "c"),
	))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !slices.Equal(got[0].Replicas, []string{"a", "b", "c"}) || len(got[0].Ranges) != 3 {
		t.Fatalf("groups = %+v", got)
	}
}
