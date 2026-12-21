package view

// NodesStatus is the view returned by GET /node/clusterStatus/... (RGO-37 owns the rest of this
// package and reuses these types). Only the constructor for Management API endpoint states is
// ported: Java's gossip-string parser (NodesStatus(String, String, Map)) is JMX-only and dropped.
//
// Java member                       | Go member                      | Notes
// NodesStatus(String, EndpointStates) | NewNodesStatusFromEndpointStates |
// NodesStatus(List<GossipInfo>)     | NodesStatus{EndpointStates: ...} | Struct literal.
// Jackson output                    | MarshalJSON / appendJSON       | Doubles as Double.toString ("0.0"); dc, rack keys and endpointNames sorted (Java: HashMap/HashSet order, a documented deviation, see testdata/javaviews/README.md).

import (
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const notAvailable = "Not available"

// NodeType is NodesStatus.NodeType; it marshals as Java's enum name.
type NodeType string

const (
	NodeTypeCassandra NodeType = "CASSANDRA"
	NodeTypeStargate  NodeType = "STARGATE"
)

// NodesStatus is Java's NodesStatus.
type NodesStatus struct {
	EndpointStates []GossipInfo `json:"endpointStates"`
}

// GossipInfo is NodesStatus.GossipInfo. Endpoints is keyed by datacenter, then rack; the
// endpoints of a rack keep the order of the endpoint states. EndpointNames is Java's
// Set<String>, sorted.
type GossipInfo struct {
	SourceNode    string                                `json:"sourceNode"`
	Endpoints     map[string]map[string][]EndpointState `json:"endpoints"`
	TotalLoad     float64                               `json:"totalLoad"`
	EndpointNames []string                              `json:"endpointNames"`
}

// EndpointState is NodesStatus.EndpointState.
type EndpointState struct {
	Endpoint       string   `json:"endpoint"`
	HostID         string   `json:"hostId"`
	DC             string   `json:"dc"`
	Rack           string   `json:"rack"`
	Status         string   `json:"status"`
	Severity       float64  `json:"severity"`
	ReleaseVersion string   `json:"releaseVersion"`
	Tokens         string   `json:"tokens"`
	Load           float64  `json:"load"`
	Type           NodeType `json:"type"`
}

// NewNodesStatusFromEndpointStates builds the status from the Management API's endpoint states
// (EndpointStates.entity) as seen from sourceNode.
//
// Java: NodesStatus.NodesStatus(String, EndpointStates)
func NewNodesStatusFromEndpointStates(sourceNode string, states []map[string]string) NodesStatus {
	return NodesStatus{EndpointStates: []GossipInfo{processEndpointStates(sourceNode, states)}}
}

// Java: NodesStatus.processEndpointStates
func processEndpointStates(sourceNode string, maps []map[string]string) GossipInfo {
	var endpointStates []EndpointState
	endpoints := map[string]struct{}{}
	totalLoad := 0.0

	for _, m := range maps {
		endpoint := getOrDefault(m, "ENDPOINT_IP", notAvailable)

		var simpleState string
		if isAlive, ok := m["IS_ALIVE"]; ok {
			if parseJavaBoolean(isAlive) {
				simpleState = "UP"
			} else {
				simpleState = "DOWN"
			}
		} else {
			simpleState = "UNKNOWN"
		}

		var status string
		rawStatus, ok := m["STATUS_WITH_PORT"]
		if !ok {
			rawStatus, ok = m["STATUS"]
		}
		if ok {
			if i := strings.Index(rawStatus, ","); i >= 0 {
				rawStatus = rawStatus[:i]
			}
			status = rawStatus + " - " + simpleState
		} else {
			status = notAvailable
		}
		// Only add nodes that haven't left the cluster (they could still appear in Gossip state for
		// a while)
		lower := strings.ToLower(status)
		if strings.Contains(lower, "left") || strings.Contains(lower, "removed") {
			continue
		}

		dc := getOrDefault(m, "DC", notAvailable)
		rack := getOrDefault(m, "RACK", notAvailable)
		severity, err := parseJavaDouble(getOrDefault(m, "SEVERITY", "0"))
		if err != nil {
			severity = 0.0
		}
		releaseVersion := getOrDefault(m, "RELEASE_VERSION", notAvailable)
		hostID := getOrDefault(m, "HOST_ID", notAvailable)
		tokens := getOrDefault(m, "TOKENS", notAvailable)

		load, err := parseJavaDouble(getOrDefault(m, "LOAD", "0"))
		if err != nil {
			load = 0.0
		}
		totalLoad += load
		nodeType := NodeTypeCassandra
		if m["X10"] == "stargate" {
			nodeType = NodeTypeStargate
		}

		endpoints[endpoint] = struct{}{}
		endpointStates = append(endpointStates, EndpointState{
			Endpoint:       endpoint,
			HostID:         hostID,
			DC:             dc,
			Rack:           rack,
			Status:         status,
			Severity:       severity,
			ReleaseVersion: releaseVersion,
			Tokens:         tokens,
			Load:           load,
			Type:           nodeType,
		})
	}

	names := make([]string, 0, len(endpoints))
	for e := range endpoints {
		names = append(names, e)
	}
	slices.Sort(names)

	return GossipInfo{
		SourceNode:    sourceNode,
		Endpoints:     sortByDcAndRack(endpointStates),
		TotalLoad:     totalLoad,
		EndpointNames: names,
	}
}

// Java: NodesStatus.sortByDcAndRack
func sortByDcAndRack(endpointStates []EndpointState) map[string]map[string][]EndpointState {
	byDcAndRack := map[string]map[string][]EndpointState{}
	for _, s := range endpointStates {
		byRack, ok := byDcAndRack[s.DC]
		if !ok {
			byRack = map[string][]EndpointState{}
			byDcAndRack[s.DC] = byRack
		}
		byRack[s.Rack] = append(byRack[s.Rack], s)
	}
	return byDcAndRack
}

func getOrDefault(m map[string]string, key, def string) string {
	if v, ok := m[key]; ok {
		return v
	}
	return def
}

// parseJavaBoolean is Boolean.parseBoolean: true only for "true", ignoring case.
func parseJavaBoolean(s string) bool {
	return strings.EqualFold(s, "true")
}

// javaDouble is the grammar Double.parseDouble accepts once surrounding whitespace is trimmed
// (Double.valueOf's FloatingDecimal): an optional sign, then NaN, Infinity, a decimal number with
// an optional exponent, or a hex number with a binary exponent, the last two with an optional
// f/F/d/D suffix.
var javaDouble = regexp.MustCompile(`^[+-]?(?:NaN|Infinity|(?:(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|0[xX](?:[0-9a-fA-F]+\.?[0-9a-fA-F]*|\.[0-9a-fA-F]+)[pP][+-]?[0-9]+)[fFdD]?)$`)

var errNotJavaDouble = errors.New("not a Java double")

// parseJavaDouble is Double.parseDouble: it accepts what Java accepts and rejects Go-only forms
// ("inf", underscores, hex without exponent) that strconv.ParseFloat would take.
func parseJavaDouble(s string) (float64, error) {
	s = strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
	if !javaDouble.MatchString(s) {
		return 0, errNotJavaDouble
	}
	switch strings.TrimLeft(s, "+-") {
	case "NaN", "Infinity":
		// strconv spells these the same way.
		return strconv.ParseFloat(s, 64)
	}
	// The grammar ends in exponent digits or a plain digit/dot, so only the suffix is trimmed.
	f, err := strconv.ParseFloat(strings.TrimRight(s, "fFdD"), 64)
	var numErr *strconv.NumError
	if errors.As(err, &numErr) && numErr.Err == strconv.ErrRange { //nolint:errorlint // ParseFloat sets NumError.Err to the ErrRange sentinel itself
		// Java rounds out-of-range values to ±Infinity or ±0 instead of failing.
		return f, nil
	}
	return f, err
}

// MarshalJSON writes the status as Jackson does: doubles as Java writes them ("0.0", not "0"),
// strings with Jackson's escaping, and map keys sorted (Java: HashMap order).
func (n NodesStatus) MarshalJSON() ([]byte, error) {
	return n.appendJSON(nil), nil
}

// Java: NodesStatus (endpointStates)
func (n NodesStatus) appendJSON(b []byte) []byte {
	o := newObject()
	l := []byte{'['}
	for i, g := range n.EndpointStates {
		if i > 0 {
			l = append(l, ',')
		}
		l = g.appendJSON(l)
	}
	o.raw("endpointStates", append(l, ']'))
	return append(b, o.bytes()...)
}

// Java: NodesStatus.GossipInfo
func (g GossipInfo) appendJSON(b []byte) []byte {
	o := newObject()
	o.str("sourceNode", g.SourceNode)
	dcs := newObject()
	for _, dc := range sortedKeys(g.Endpoints) {
		racks := newObject()
		for _, rack := range sortedKeys(g.Endpoints[dc]) {
			l := []byte{'['}
			for i, e := range g.Endpoints[dc][rack] {
				if i > 0 {
					l = append(l, ',')
				}
				l = e.appendJSON(l)
			}
			racks.raw(rack, append(l, ']'))
		}
		dcs.raw(dc, racks.bytes())
	}
	o.raw("endpoints", dcs.bytes())
	o.double("totalLoad", g.TotalLoad)
	o.strings("endpointNames", nonNil(g.EndpointNames))
	return append(b, o.bytes()...)
}

// Java: NodesStatus.EndpointState
func (e EndpointState) appendJSON(b []byte) []byte {
	o := newObject()
	o.str("endpoint", e.Endpoint)
	o.str("hostId", e.HostID)
	o.str("dc", e.DC)
	o.str("rack", e.Rack)
	o.str("status", e.Status)
	o.double("severity", e.Severity)
	o.str("releaseVersion", e.ReleaseVersion)
	o.str("tokens", e.Tokens)
	o.double("load", e.Load)
	o.str("type", string(e.Type))
	return append(b, o.bytes()...)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
