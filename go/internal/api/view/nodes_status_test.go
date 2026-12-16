package view

// Port of NodesStatusHttpTest: NodesStatus built from Management API endpoint states.

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
)

const mockSourceNode = "mockSourceNode"

// testSingleNode is NodesStatusHttpTest.testSingleNode.
func testSingleNode(t *testing.T, input map[string]string, expectedDC, expectedRack string, requirements func(*testing.T, EndpointState)) {
	t.Helper()
	nodesStatus := NewNodesStatusFromEndpointStates(mockSourceNode, []map[string]string{input})

	if len(nodesStatus.EndpointStates) != 1 {
		t.Fatalf("endpointStates has %d entries, want 1", len(nodesStatus.EndpointStates))
	}
	gossipInfo := nodesStatus.EndpointStates[0]
	if gossipInfo.SourceNode != mockSourceNode {
		t.Errorf("sourceNode = %q", gossipInfo.SourceNode)
	}
	if got := keys(gossipInfo.Endpoints); !slices.Equal(got, []string{expectedDC}) {
		t.Fatalf("endpoints keys = %v, want [%s]", got, expectedDC)
	}
	if got := keys(gossipInfo.Endpoints[expectedDC]); !slices.Equal(got, []string{expectedRack}) {
		t.Fatalf("endpoints[%s] keys = %v, want [%s]", expectedDC, got, expectedRack)
	}
	requirements(t, gossipInfo.Endpoints[expectedDC][expectedRack][0])
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func endpointsOf(states []EndpointState) []string {
	out := make([]string, 0, len(states))
	for _, s := range states {
		out = append(out, s.Endpoint)
	}
	slices.Sort(out)
	return out
}

func TestNodesStatusHttp_testRegularValues(t *testing.T) {
	testSingleNode(t, map[string]string{
		"DC":               "dc1",
		"RACK":             "rack1",
		"ENDPOINT_IP":      "10.0.0.1",
		"IS_ALIVE":         "true",
		"STATUS_WITH_PORT": "NORMAL,-1181245519517832414",
		"SEVERITY":         "1.0",
		"RELEASE_VERSION":  "4.0.0",
		"HOST_ID":          "061cef57-4cfc-40d5-9671-5ff412f7b292",
		"TOKENS":           "-1181245519517832414,-2148609762596367912",
		"LOAD":             "2.0",
	}, "dc1", "rack1", func(t *testing.T, s EndpointState) {
		want := EndpointState{
			Endpoint:       "10.0.0.1",
			HostID:         "061cef57-4cfc-40d5-9671-5ff412f7b292",
			DC:             "dc1",
			Rack:           "rack1",
			Status:         "NORMAL - UP",
			Severity:       1.0,
			ReleaseVersion: "4.0.0",
			Tokens:         "-1181245519517832414,-2148609762596367912",
			Load:           2.0,
			Type:           NodeTypeCassandra,
		}
		if s != want {
			t.Errorf("endpoint state = %+v\nwant %+v", s, want)
		}
	})
}

func TestNodesStatusHttp_testMissingValues(t *testing.T) {
	testSingleNode(t, map[string]string{}, "Not available", "Not available", func(t *testing.T, s EndpointState) {
		want := EndpointState{
			Endpoint:       "Not available",
			HostID:         "Not available",
			DC:             "Not available",
			Rack:           "Not available",
			Status:         "Not available",
			Severity:       0.0,
			ReleaseVersion: "Not available",
			Tokens:         "Not available",
			Load:           0.0,
			Type:           NodeTypeCassandra,
		}
		if s != want {
			t.Errorf("endpoint state = %+v\nwant %+v", s, want)
		}
	})
}

func TestNodesStatusHttp_testSimpleStateUnknown(t *testing.T) {
	testSingleNode(t, map[string]string{
		"DC":   "dc1",
		"RACK": "rack1",
		// missing IS_ALIVE
		"STATUS_WITH_PORT": "NORMAL,-1181245519517832414",
	}, "dc1", "rack1", func(t *testing.T, s EndpointState) {
		if s.Status != "NORMAL - UNKNOWN" {
			t.Errorf("status = %q", s.Status)
		}
	})
}

func TestNodesStatusHttp_testFallbackToStatus(t *testing.T) {
	testSingleNode(t, map[string]string{
		"DC":       "dc1",
		"RACK":     "rack1",
		"IS_ALIVE": "true",
		// missing STATUS_WITH_PORT, but STATUS present:
		"STATUS": "NORMAL,-1181245519517832414",
	}, "dc1", "rack1", func(t *testing.T, s EndpointState) {
		if s.Status != "NORMAL - UP" {
			t.Errorf("status = %q", s.Status)
		}
	})
}

func TestNodesStatusHttp_testMalformedDoubles(t *testing.T) {
	testSingleNode(t, map[string]string{
		"DC":       "dc1",
		"RACK":     "rack1",
		"SEVERITY": "foo",
		"LOAD":     "bar",
	}, "dc1", "rack1", func(t *testing.T, s EndpointState) {
		if s.Severity != 0.0 || s.Load != 0.0 {
			t.Errorf("severity = %v, load = %v", s.Severity, s.Load)
		}
	})
}

func TestNodesStatusHttp_testStargateNode(t *testing.T) {
	testSingleNode(t, map[string]string{
		"DC":   "dc1",
		"RACK": "rack1",
		"X10":  "stargate",
	}, "dc1", "rack1", func(t *testing.T, s EndpointState) {
		if s.Type != NodeTypeStargate {
			t.Errorf("type = %q", s.Type)
		}
	})
}

func TestNodesStatusHttp_testX10NotStargateNode(t *testing.T) {
	testSingleNode(t, map[string]string{
		"DC":   "dc1",
		"RACK": "rack1",
		"X10":  "something else",
	}, "dc1", "rack1", func(t *testing.T, s EndpointState) {
		if s.Type != NodeTypeCassandra {
			t.Errorf("type = %q", s.Type)
		}
	})
}

func TestNodesStatusHttp_testRemovedNodes(t *testing.T) {
	nodesStatus := NewNodesStatusFromEndpointStates(mockSourceNode, []map[string]string{
		{"STATUS_WITH_PORT": "LEFT"},
		{"STATUS_WITH_PORT": "REMOVED"},
	})

	if len(nodesStatus.EndpointStates) != 1 {
		t.Fatalf("endpointStates has %d entries, want 1", len(nodesStatus.EndpointStates))
	}
	gossipInfo := nodesStatus.EndpointStates[0]
	if gossipInfo.Endpoints == nil || len(gossipInfo.Endpoints) != 0 {
		t.Errorf("endpoints = %#v, want empty non-nil map", gossipInfo.Endpoints)
	}
	if gossipInfo.EndpointNames == nil || len(gossipInfo.EndpointNames) != 0 {
		t.Errorf("endpointNames = %#v, want empty non-nil slice", gossipInfo.EndpointNames)
	}
}

func TestNodesStatusHttp_testMultiNodes(t *testing.T) {
	nodesStatus := NewNodesStatusFromEndpointStates(mockSourceNode, []map[string]string{
		{"DC": "dc1", "RACK": "rack1", "ENDPOINT_IP": "10.0.0.1", "LOAD": "1.0"},
		{"DC": "dc1", "RACK": "rack1", "ENDPOINT_IP": "10.0.0.2", "LOAD": "2.0"},
		{"DC": "dc1", "RACK": "rack2", "ENDPOINT_IP": "10.0.0.3", "LOAD": "3.0"},
		{"DC": "dc2", "RACK": "rack1", "ENDPOINT_IP": "10.0.0.4", "LOAD": "4.0"},
	})

	if len(nodesStatus.EndpointStates) != 1 {
		t.Fatalf("endpointStates has %d entries, want 1", len(nodesStatus.EndpointStates))
	}
	gossipInfo := nodesStatus.EndpointStates[0]

	if gossipInfo.SourceNode != mockSourceNode {
		t.Errorf("sourceNode = %q", gossipInfo.SourceNode)
	}
	if gossipInfo.TotalLoad != 10.0 {
		t.Errorf("totalLoad = %v", gossipInfo.TotalLoad)
	}
	if want := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}; !slices.Equal(gossipInfo.EndpointNames, want) {
		t.Errorf("endpointNames = %v, want %v", gossipInfo.EndpointNames, want)
	}
	if got := keys(gossipInfo.Endpoints); !slices.Equal(got, []string{"dc1", "dc2"}) {
		t.Fatalf("dcs = %v", got)
	}
	if got := keys(gossipInfo.Endpoints["dc1"]); !slices.Equal(got, []string{"rack1", "rack2"}) {
		t.Fatalf("dc1 racks = %v", got)
	}
	if got := endpointsOf(gossipInfo.Endpoints["dc1"]["rack1"]); !slices.Equal(got, []string{"10.0.0.1", "10.0.0.2"}) {
		t.Errorf("dc1/rack1 = %v", got)
	}
	if got := endpointsOf(gossipInfo.Endpoints["dc1"]["rack2"]); !slices.Equal(got, []string{"10.0.0.3"}) {
		t.Errorf("dc1/rack2 = %v", got)
	}
	if got := keys(gossipInfo.Endpoints["dc2"]); !slices.Equal(got, []string{"rack1"}) {
		t.Fatalf("dc2 racks = %v", got)
	}
	if got := endpointsOf(gossipInfo.Endpoints["dc2"]["rack1"]); !slices.Equal(got, []string{"10.0.0.4"}) {
		t.Errorf("dc2/rack1 = %v", got)
	}
}

// Beyond the Java tests: a DOWN node, a STATUS with "left" anywhere (case-insensitive), the
// endpointNames set, and Java's Double.parseDouble forms.
func TestNodesStatusHttp_edgeCases(t *testing.T) {
	nodesStatus := NewNodesStatusFromEndpointStates("src", []map[string]string{
		{"DC": "dc1", "RACK": "r1", "ENDPOINT_IP": "10.0.0.2", "IS_ALIVE": "FALSE", "STATUS": "NORMAL", "LOAD": " 1e3 "},
		{"DC": "dc1", "RACK": "r1", "ENDPOINT_IP": "10.0.0.2", "IS_ALIVE": "TRUE", "STATUS": "NORMAL", "LOAD": "2.5d"},
		{"DC": "dc1", "RACK": "r1", "ENDPOINT_IP": "10.0.0.9", "STATUS_WITH_PORT": "Left,123"},
		{"DC": "dc1", "RACK": "r1", "ENDPOINT_IP": "10.0.0.1", "STATUS": "BOOT", "LOAD": "inf"},
	})
	g := nodesStatus.EndpointStates[0]
	if want := []string{"10.0.0.1", "10.0.0.2"}; !slices.Equal(g.EndpointNames, want) {
		t.Errorf("endpointNames = %v, want %v", g.EndpointNames, want)
	}
	states := g.Endpoints["dc1"]["r1"]
	var statuses []string
	for _, s := range states {
		statuses = append(statuses, s.Status)
	}
	if want := []string{"NORMAL - DOWN", "NORMAL - UP", "BOOT - UNKNOWN"}; !slices.Equal(statuses, want) {
		t.Errorf("statuses = %v, want %v (response order)", statuses, want)
	}
	if g.TotalLoad != 1002.5 {
		t.Errorf("totalLoad = %v, want 1002.5 (\"inf\" is not a Java double)", g.TotalLoad)
	}
}

func TestParseJavaDouble(t *testing.T) {
	ok := map[string]float64{
		"0": 0, "1.0": 1, "-2.5": -2.5, "+3": 3, ".5": 0.5, "5.": 5, "1e3": 1000, "1E-1": 0.1,
		" 7 ": 7, "1.5f": 1.5, "2D": 2, "0x10p0": 16, "0x1.8p1": 3, "26165.0": 26165,
	}
	for in, want := range ok {
		got, err := parseJavaDouble(in)
		if err != nil || got != want {
			t.Errorf("parseJavaDouble(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "foo", "inf", "Inf", "+Inf", "1_000", "0x10", "1e", "e1", ".", "NaNx"} {
		if _, err := parseJavaDouble(in); err == nil {
			t.Errorf("parseJavaDouble(%q) succeeded, want error", in)
		}
	}
	for _, in := range []string{"NaN", "-Infinity", "Infinity"} {
		if _, err := parseJavaDouble(in); err != nil {
			t.Errorf("parseJavaDouble(%q): %v", in, err)
		}
	}
}

func TestNodesStatus_JSONFieldNames(t *testing.T) {
	ns := NewNodesStatusFromEndpointStates("src", []map[string]string{
		{"DC": "dc1", "RACK": "r1", "ENDPOINT_IP": "10.0.0.1", "X10": "stargate"},
	})
	b, err := json.Marshal(ns)
	if err != nil {
		t.Fatal(err)
	}
	var got any
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"endpointStates": []any{map[string]any{
		"sourceNode": "src",
		"endpoints": map[string]any{"dc1": map[string]any{"r1": []any{map[string]any{
			"endpoint": "10.0.0.1", "hostId": "Not available", "dc": "dc1", "rack": "r1",
			"status": "Not available", "severity": 0.0, "releaseVersion": "Not available",
			"tokens": "Not available", "load": 0.0, "type": "STARGATE",
		}}}},
		"totalLoad":     0.0,
		"endpointNames": []any{"10.0.0.1"},
	}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("JSON = %s", b)
	}
}

// NodesStatusTest parses JMX gossip strings (NodesStatus(String, String, Map)), which Go does not
// port.
func TestNodesStatus_testParseIPv4EndpointStatusString(t *testing.T) { t.Skip("dropped: JMX") }

func TestNodesStatus_testParseIPv4EndpointWithHostnameStatusString(t *testing.T) {
	t.Skip("dropped: JMX")
}

func TestNodesStatus_testParseIPv6Endpoint22StatusString(t *testing.T) { t.Skip("dropped: JMX") }

func TestNodesStatus_testParseIPv6Endpoint22WithHostnameStatusString(t *testing.T) {
	t.Skip("dropped: JMX")
}

func TestNodesStatus_testParseIPv6Endpoint21StatusString(t *testing.T) { t.Skip("dropped: JMX") }

func TestNodesStatus_testParseIPv6Endpoint21WithHostnameStatusString(t *testing.T) {
	t.Skip("dropped: JMX")
}

func TestNodesStatus_testParseIPv4EndpointCassandraStatusString(t *testing.T) {
	t.Skip("dropped: JMX")
}

func TestNodesStatus_testParseIPv4EndpointCassandraWithHostnameStatusString(t *testing.T) {
	t.Skip("dropped: JMX")
}

func TestNodesStatus_testParseIPv6EndpointCassandraStatusString(t *testing.T) {
	t.Skip("dropped: JMX")
}

func TestNodesStatus_testParseIPv6EndpointCassandraWithHostnameStatusString(t *testing.T) {
	t.Skip("dropped: JMX")
}
