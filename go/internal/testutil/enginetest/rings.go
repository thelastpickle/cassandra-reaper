package enginetest

import (
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// The rings below are the static ring builders of Java's RepairRunnerTest (also copied into
// RepairRunnerHangingTest) and RepairRunnerTopologyChangeTest, entries in Java's insertion order.
// Each call returns a fresh value.

// AddRangeToMap puts the range (start, end] replicated by hosts into m, replacing the endpoints
// of an equal range (Java's map.put) or appending, and returns m.
//
// Java: RepairRunnerTest.addRangeToMap
func AddRangeToMap(m management.RangeToEndpoints, start, end string, hosts ...string) management.RangeToEndpoints {
	rng := []string{start, end}
	eps := slices.Clone(hosts)
	for i := range m {
		if slices.Equal(m[i].Range, rng) {
			m[i].Endpoints = eps
			return m
		}
	}
	return append(m, management.RangeEndpoints{Range: rng, Endpoints: eps})
}

// ThreeNodeCluster is three ranges over hosts a1..a3.
//
// Java: RepairRunnerTest.threeNodeCluster
func ThreeNodeCluster() management.RangeToEndpoints {
	var m management.RangeToEndpoints
	m = AddRangeToMap(m, "0", "50", "a1", "a2", "a3")
	m = AddRangeToMap(m, "50", "100", "a2", "a3", "a1")
	m = AddRangeToMap(m, "100", "0", "a3", "a1", "a2")
	return m
}

// ThreeNodeClusterWithIps is three ranges over 127.0.0.1..3.
//
// Java: RepairRunnerTest.threeNodeClusterWithIps
func ThreeNodeClusterWithIps() management.RangeToEndpoints {
	var m management.RangeToEndpoints
	m = AddRangeToMap(m, "0", "100", "127.0.0.1", "127.0.0.2", "127.0.0.3")
	m = AddRangeToMap(m, "100", "200", "127.0.0.2", "127.0.0.3", "127.0.0.1")
	m = AddRangeToMap(m, "200", "0", "127.0.0.3", "127.0.0.1", "127.0.0.2")
	return m
}

// ScyllaThreeNodeClusterWithIps is ThreeNodeClusterWithIps as Scylla reports it: the wrapping
// range split into ("", 0] and (200, "").
//
// Java: RepairRunnerTest.scyllaThreeNodeClusterWithIps
func ScyllaThreeNodeClusterWithIps() management.RangeToEndpoints {
	var m management.RangeToEndpoints
	m = AddRangeToMap(m, "", "0", "127.0.0.3", "127.0.0.1", "127.0.0.2")
	m = AddRangeToMap(m, "0", "100", "127.0.0.1", "127.0.0.2", "127.0.0.3")
	m = AddRangeToMap(m, "100", "200", "127.0.0.2", "127.0.0.3", "127.0.0.1")
	m = AddRangeToMap(m, "200", "", "127.0.0.3", "127.0.0.1", "127.0.0.2")
	return m
}

// SixNodeCluster is six ranges over hosts a1..a6.
//
// Java: RepairRunnerTest.sixNodeCluster
func SixNodeCluster() management.RangeToEndpoints {
	var m management.RangeToEndpoints
	m = AddRangeToMap(m, "0", "50", "a1", "a2", "a3")
	m = AddRangeToMap(m, "50", "100", "a2", "a3", "a4")
	m = AddRangeToMap(m, "100", "150", "a3", "a4", "a5")
	m = AddRangeToMap(m, "150", "200", "a4", "a5", "a6")
	m = AddRangeToMap(m, "200", "250", "a5", "a6", "a1")
	m = AddRangeToMap(m, "250", "0", "a6", "a1", "a2")
	return m
}

// FourNodeClusterAfterBootstrap is ThreeNodeClusterWithIps after 127.0.0.4 joined at token 50.
//
// Java: RepairRunnerTopologyChangeTest.fourNodeClusterAfterBootstrap
func FourNodeClusterAfterBootstrap() management.RangeToEndpoints {
	var m management.RangeToEndpoints
	m = AddRangeToMap(m, "0", "50", "127.0.0.1", "127.0.0.4", "127.0.0.2")
	m = AddRangeToMap(m, "50", "100", "127.0.0.4", "127.0.0.2", "127.0.0.3")
	m = AddRangeToMap(m, "100", "200", "127.0.0.2", "127.0.0.3", "127.0.0.1")
	m = AddRangeToMap(m, "200", "0", "127.0.0.3", "127.0.0.1", "127.0.0.4")
	return m
}

// TwoNodeClusterAfterBootstrap is two ranges over 127.0.0.1 and 127.0.0.3.
//
// Java: RepairRunnerTopologyChangeTest.twoNodeClusterAfterBootstrap
func TwoNodeClusterAfterBootstrap() management.RangeToEndpoints {
	var m management.RangeToEndpoints
	m = AddRangeToMap(m, "0", "200", "127.0.0.1", "127.0.0.3")
	m = AddRangeToMap(m, "200", "0", "127.0.0.3", "127.0.0.1")
	return m
}

// ThreeNodeClusterEndpoint is an endpoint-to-host-ID map for host1..host3.
//
// Java: RepairRunnerTest.threeNodeClusterEndpoint
func ThreeNodeClusterEndpoint() map[string]string {
	return map[string]string{"host1": "hostId1", "host2": "hostId2", "host3": "hostId3"}
}

// SixNodeClusterEndpoint is an endpoint-to-host-ID map for host1..host6.
//
// Java: RepairRunnerTest.sixNodeClusterEndpoint
func SixNodeClusterEndpoint() map[string]string {
	return map[string]string{
		"host1": "hostId1", "host2": "hostId2", "host3": "hostId3",
		"host4": "hostId4", "host5": "hostId5", "host6": "hostId6",
	}
}
