package service

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

type fixtureFile struct {
	Generator string        `json:"generator"`
	Seed      int64         `json:"seed"`
	Cases     []fixtureCase `json:"cases"`
}

type fixtureCase struct {
	Name              string           `json:"name"`
	Partitioner       string           `json:"partitioner"`
	TotalSegmentCount int              `json:"totalSegmentCount"`
	RingTokens        []string         `json:"ringTokens"`
	IncrementalRepair bool             `json:"incrementalRepair"`
	CassandraVersion  string           `json:"cassandraVersion"`
	ReplicasToRange   []fixtureReplica `json:"replicasToRange"`
	Segments          [][][2]string    `json:"segments"`
	Error             string           `json:"error"`
}

type fixtureReplica struct {
	Replicas []string    `json:"replicas"`
	Ranges   [][2]string `json:"ranges"`
}

func loadFixture(t *testing.T) fixtureFile {
	t.Helper()
	data, err := os.ReadFile("testdata/segmentgen/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var f fixtureFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func fixtureRanges(t *testing.T, in [][2]string) []core.RingRange {
	t.Helper()
	out := make([]core.RingRange, len(in))
	for i, r := range in {
		rr, err := core.ParseRingRange(r[0], r[1])
		if err != nil {
			t.Fatal(err)
		}
		out[i] = rr
	}
	return out
}

func TestSegmentGenerator_differentialFixture(t *testing.T) {
	f := loadFixture(t)
	if len(f.Cases) != 24 {
		t.Fatalf("fixture has %d cases, want 24", len(f.Cases))
	}
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			g := quietGenerator(t, c.Partitioner)
			var rtr []ReplicaRanges
			for _, r := range c.ReplicasToRange {
				rtr = append(rtr, ReplicaRanges{Replicas: r.Replicas, Ranges: fixtureRanges(t, r.Ranges)})
			}
			segs, err := g.GenerateSegments(c.TotalSegmentCount, bigs(t, c.RingTokens...), c.IncrementalRepair, rtr, c.CassandraVersion)
			if c.Error != "" {
				if err == nil || err.Error() != c.Error {
					t.Fatalf("error = %v, want %q", err, c.Error)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(segs) != len(c.Segments) {
				t.Fatalf("len = %d, want %d", len(segs), len(c.Segments))
			}
			for i, want := range c.Segments {
				got := segs[i]
				if len(got.TokenRanges) != len(want) {
					t.Fatalf("segment %d: %d ranges, want %d", i, len(got.TokenRanges), len(want))
				}
				for j, w := range want {
					r := got.TokenRanges[j]
					if r.Start.String() != w[0] || r.End.String() != w[1] {
						t.Fatalf("segment %d range %d = %s, want (%s,%s]", i, j, r, w[0], w[1])
					}
				}
				if got.BaseRange.Start.Cmp(got.TokenRanges[0].Start) != 0 || got.BaseRange.End.Cmp(got.TokenRanges[0].End) != 0 {
					t.Errorf("segment %d: BaseRange %s != TokenRanges[0] %s", i, got.BaseRange, got.TokenRanges[0])
				}
			}
		})
	}
}

// TestSegmentGeneratorFixture_Coverage guards the fixture itself, so a regeneration cannot
// silently drop a path.
func TestSegmentGeneratorFixture_Coverage(t *testing.T) {
	var murmur, random, subdivision, coalescing, incremental, withError, large bool
	for _, c := range loadFixture(t).Cases {
		murmur = murmur || strings.HasSuffix(c.Partitioner, "Murmur3Partitioner")
		random = random || strings.HasSuffix(c.Partitioner, "RandomPartitioner")
		old := strings.HasPrefix(c.CassandraVersion, "1.") || strings.HasPrefix(c.CassandraVersion, "2.0") ||
			strings.HasPrefix(c.CassandraVersion, "2.1")
		if len(c.RingTokens) < c.TotalSegmentCount || old {
			subdivision = true
		} else if len(c.ReplicasToRange) >= 2 && c.Error == "" {
			coalescing = true
		}
		incremental = incremental || c.IncrementalRepair
		withError = withError || c.Error != ""
		large = large || len(c.RingTokens) >= 32
	}
	for name, ok := range map[string]bool{
		"Murmur3": murmur, "Random": random, "subdivision": subdivision, "coalescing with >= 2 groups": coalescing,
		"incremental": incremental, "error": withError, ">= 32 tokens": large,
	} {
		if !ok {
			t.Errorf("fixture has no %s case", name)
		}
	}
}
