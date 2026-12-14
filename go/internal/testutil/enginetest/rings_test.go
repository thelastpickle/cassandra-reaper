package enginetest

import (
	"maps"
	"reflect"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

func re(start, end string, hosts ...string) management.RangeEndpoints {
	return management.RangeEndpoints{Range: []string{start, end}, Endpoints: hosts}
}

func TestRings_matchJavaBuilders(t *testing.T) {
	cases := []struct {
		name string
		got  management.RangeToEndpoints
		want management.RangeToEndpoints
	}{
		{"ThreeNodeCluster", ThreeNodeCluster(), management.RangeToEndpoints{
			re("0", "50", "a1", "a2", "a3"),
			re("50", "100", "a2", "a3", "a1"),
			re("100", "0", "a3", "a1", "a2"),
		}},
		{"ThreeNodeClusterWithIps", ThreeNodeClusterWithIps(), management.RangeToEndpoints{
			re("0", "100", "127.0.0.1", "127.0.0.2", "127.0.0.3"),
			re("100", "200", "127.0.0.2", "127.0.0.3", "127.0.0.1"),
			re("200", "0", "127.0.0.3", "127.0.0.1", "127.0.0.2"),
		}},
		{"ScyllaThreeNodeClusterWithIps", ScyllaThreeNodeClusterWithIps(), management.RangeToEndpoints{
			re("", "0", "127.0.0.3", "127.0.0.1", "127.0.0.2"),
			re("0", "100", "127.0.0.1", "127.0.0.2", "127.0.0.3"),
			re("100", "200", "127.0.0.2", "127.0.0.3", "127.0.0.1"),
			re("200", "", "127.0.0.3", "127.0.0.1", "127.0.0.2"),
		}},
		{"SixNodeCluster", SixNodeCluster(), management.RangeToEndpoints{
			re("0", "50", "a1", "a2", "a3"),
			re("50", "100", "a2", "a3", "a4"),
			re("100", "150", "a3", "a4", "a5"),
			re("150", "200", "a4", "a5", "a6"),
			re("200", "250", "a5", "a6", "a1"),
			re("250", "0", "a6", "a1", "a2"),
		}},
		{"FourNodeClusterAfterBootstrap", FourNodeClusterAfterBootstrap(), management.RangeToEndpoints{
			re("0", "50", "127.0.0.1", "127.0.0.4", "127.0.0.2"),
			re("50", "100", "127.0.0.4", "127.0.0.2", "127.0.0.3"),
			re("100", "200", "127.0.0.2", "127.0.0.3", "127.0.0.1"),
			re("200", "0", "127.0.0.3", "127.0.0.1", "127.0.0.4"),
		}},
		{"TwoNodeClusterAfterBootstrap", TwoNodeClusterAfterBootstrap(), management.RangeToEndpoints{
			re("0", "200", "127.0.0.1", "127.0.0.3"),
			re("200", "0", "127.0.0.3", "127.0.0.1"),
		}},
	}
	for _, c := range cases {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s() =\n%v\nwant\n%v", c.name, c.got, c.want)
		}
	}
}

func TestRings_freshEachCall(t *testing.T) {
	a := ThreeNodeCluster()
	a[0].Endpoints[0] = "changed"
	if ThreeNodeCluster()[0].Endpoints[0] != "a1" {
		t.Fatal("ThreeNodeCluster shares state between calls")
	}
}

func TestAddRangeToMap_replacesAnExistingRange(t *testing.T) {
	m := AddRangeToMap(nil, "0", "10", "a")
	m = AddRangeToMap(m, "10", "0", "b")
	m = AddRangeToMap(m, "0", "10", "c", "d") // Java map.put on an existing key
	want := management.RangeToEndpoints{re("0", "10", "c", "d"), re("10", "0", "b")}
	if !reflect.DeepEqual(m, want) {
		t.Fatalf("got %v, want %v", m, want)
	}
}

func TestEndpointMaps_matchJavaBuilders(t *testing.T) {
	if got, want := ThreeNodeClusterEndpoint(), map[string]string{
		"host1": "hostId1", "host2": "hostId2", "host3": "hostId3",
	}; !maps.Equal(got, want) {
		t.Errorf("ThreeNodeClusterEndpoint() = %v, want %v", got, want)
	}
	if got, want := SixNodeClusterEndpoint(), map[string]string{
		"host1": "hostId1", "host2": "hostId2", "host3": "hostId3",
		"host4": "hostId4", "host5": "hostId5", "host6": "hostId6",
	}; !maps.Equal(got, want) {
		t.Errorf("SixNodeClusterEndpoint() = %v, want %v", got, want)
	}
}
