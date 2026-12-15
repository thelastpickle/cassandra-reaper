package management

// CassandraManagementProxy is Java's ICassandraManagementProxy, limited to what kept code calls
// (repair engine, ClusterFacade, HTTP API).
//
// Dropped members, and why:
//   - listSnapshots, takeSnapshot, takeColumnFamilySnapshot: snapshots are a dropped feature.
//     clearSnapshot stays: SegmentRunner.tryClearSnapshots removes the snapshots a failed repair
//     session left behind.
//   - forceKeyspaceCompaction: forced compaction is a dropped feature.
//   - parseHumanReadableSize and KB_FACTOR, KIB_FACTOR, MB_FACTOR, GB_FACTOR, MIB_FACTOR,
//     GIB_FACTOR: only snapshot sizes use them.
//   - DEFAULT_JMX_CONNECTION_TIMEOUT: JMX is dropped.
//
// Error shape follows Java's signatures: a Java method that catches the API failure and returns
// an empty value or null has no error here (it logs and returns the zero value); a Java method
// that throws returns an error. Java null is "" for strings and nil for maps.

import (
	"context"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// CassandraManagementProxy talks to one Cassandra node. Every call that reaches the node takes
// ctx first; the implementation sets no timeout of its own.
type CassandraManagementProxy interface {
	GetHost() string
	GetUntranslatedHost(ctx context.Context) (string, error)
	// GetTokens returns the tokens of every token-owning node, sorted ascending.
	GetTokens(ctx context.Context) []*big.Int
	GetRangeToEndpointMap(ctx context.Context, keyspace string) (RangeToEndpoints, error)
	GetLocalEndpoint(ctx context.Context) (string, error)
	GetEndpointToHostID(ctx context.Context) map[string]string
	GetPartitioner(ctx context.Context) (string, error)
	GetClusterName(ctx context.Context) string
	GetKeyspaces(ctx context.Context) []string
	// GetTablesForKeyspace returns Java's Set<Table> as a slice sorted by Name.
	GetTablesForKeyspace(ctx context.Context, keyspace string) ([]core.Table, error)
	ListTablesByKeyspace(ctx context.Context) (map[string][]string, error)
	GetCassandraVersion(ctx context.Context) string
	GetLiveNodes(ctx context.Context) ([]string, error)
	GetNodesStatus(ctx context.Context) (view.NodesStatus, error)
	GetDatacenter(ctx context.Context, host string) (string, error)
	// GetTokenToEndpointMap returns nil when the endpoint states can't be read (Java null).
	GetTokenToEndpointMap(ctx context.Context) map[string]string
	GetPendingCompactions(ctx context.Context) (int, error)
	GetCompactions(ctx context.Context) []map[string]string
	// IsRepairRunning always returns true, nil, as Java's HTTP proxy does.
	IsRepairRunning(ctx context.Context) (bool, error)
	CancelAllRepairs(ctx context.Context)
	// TriggerRepair starts a repair and returns its number. handler receives the repair's status
	// changes until RemoveRepairStatusHandler(repairNo). columnFamilies is sent in the given order;
	// datacenters is accepted and not sent, as in Java; associatedTokens is sent only when
	// repairType.IsSubrange().
	TriggerRepair(ctx context.Context, keyspace string, repairParallelism core.RepairParallelism,
		columnFamilies []string, repairType core.RepairType, datacenters []string,
		handler RepairStatusHandler, associatedTokens []core.RingRange, repairThreadCount int) (int, error)
	RemoveRepairStatusHandler(repairNo int)
	// ClearSnapshot removes the snapshot snapshotName in keyspaces (Java:
	// clearSnapshot(String, String...) throws IOException).
	ClearSnapshot(ctx context.Context, snapshotName string, keyspaces ...string) error
}

// RangeEndpoints is one entry of Java's Map<List<String>, List<String>>: a token range (its
// tokens as decimal strings) and the endpoints replicating it.
type RangeEndpoints struct {
	Range     []string
	Endpoints []string
}

// RangeToEndpoints keeps the Management API's response order. Java's HashMap iteration order is
// not that order; callers whose output depends on iteration order must say how they order.
type RangeToEndpoints []RangeEndpoints

// GenericMetric is Java's core.GenericMetric, which the core package already ports with every
// field. A missing scope is "" (Java's builder writes null as " ").
type GenericMetric = core.GenericMetric

// MetricsSource is what the proxy needs from the metrics proxy (Java HttpMetricsProxy).
type MetricsSource interface {
	CollectTpPendingTasks(ctx context.Context) ([]GenericMetric, error)
}

// MetricsProxy is Java's MetricsProxy as served over HTTP (HttpMetricsProxy), limited to what
// kept code calls: pending compactions (CassandraManagementProxy.GetPendingCompactions) and
// percent repaired (Heart, through ClusterFacade).
//
// Dropped members, and why:
//   - collectTpStats, collectDroppedMessages, collectLatencyMetrics: only the dropped
//     /node/{tpstats,dropped,clientRequestLatencies} endpoints call them.
//   - collectGenericMetrics: Java's HTTP proxy returns an empty list; it only feeds dropped
//     generic-metric storage.
//   - updateGenericMetricAttribute, convertToGenericMetrics: helpers of the dropped JMX metrics
//     and of the endpoints above.
type MetricsProxy interface {
	MetricsSource
	// CollectPercentRepairedMetrics returns one metric per table of keyspaceName, scoped by table
	// name, valued in percent.
	CollectPercentRepairedMetrics(ctx context.Context, keyspaceName string) ([]GenericMetric, error)
}

// versionPattern is the DataStax Java driver 4's Version.VERSION_REGEXP:
// major.minor[.patch[.dsepatch]][-prerelease][+build].
var versionPattern = regexp.MustCompile(`^(\d+)\.(\d+)(\.\d+)?(\.\d+)?([~\-]\w[.\w]*(?:-\w[.\w]*)*)?(\+[.\w]+)?$`)

type version struct {
	major, minor, patch, dsePatch int
	preReleases                   []string // nil when there is none
}

// Java: com.datastax.oss.driver.api.core.Version.parse
func parseVersion(s string) (version, error) {
	//lint:ignore ST1005 the text is Java's exception message
	invalid := fmt.Errorf("Invalid version number: %s", s)
	m := versionPattern.FindStringSubmatch(s)
	if m == nil {
		return version{}, invalid
	}
	atoi := func(d string) (int, error) {
		n, err := strconv.ParseInt(d, 10, 32) // Integer.parseInt
		return int(n), err
	}
	var v version
	var err error
	if v.major, err = atoi(m[1]); err != nil {
		return version{}, invalid
	}
	if v.minor, err = atoi(m[2]); err != nil {
		return version{}, invalid
	}
	if m[3] != "" {
		if v.patch, err = atoi(m[3][1:]); err != nil {
			return version{}, invalid
		}
	}
	v.dsePatch = -1
	if m[4] != "" {
		if v.dsePatch, err = atoi(m[4][1:]); err != nil {
			return version{}, invalid
		}
	}
	if m[5] != "" {
		v.preReleases = strings.Split(m[5][1:], "-")
	}
	// The build part (m[6]) does not take part in comparisons.
	return v, nil
}

// Java: com.datastax.oss.driver.api.core.Version.compareTo
func (v version) compareTo(o version) int {
	for _, p := range [][2]int{{v.major, o.major}, {v.minor, o.minor}, {v.patch, o.patch}} {
		if p[0] < p[1] {
			return -1
		}
		if p[0] > p[1] {
			return 1
		}
	}
	if v.dsePatch < 0 {
		if o.dsePatch >= 0 {
			return -1
		}
	} else {
		if o.dsePatch < 0 {
			return 1
		}
		if v.dsePatch < o.dsePatch {
			return -1
		}
		if v.dsePatch > o.dsePatch {
			return 1
		}
	}
	if v.preReleases == nil {
		if o.preReleases == nil {
			return 0
		}
		return 1
	}
	if o.preReleases == nil {
		return -1
	}
	for i := 0; i < min(len(v.preReleases), len(o.preReleases)); i++ {
		if c := javaStringCompare(v.preReleases[i], o.preReleases[i]); c != 0 {
			return c
		}
	}
	switch {
	case len(v.preReleases) < len(o.preReleases):
		return -1
	case len(v.preReleases) > len(o.preReleases):
		return 1
	}
	return 0
}

// javaStringCompare is String.compareTo for the ASCII strings the version pattern admits: the
// difference of the first differing characters, else of the lengths.
func javaStringCompare(a, b string) int {
	for i := 0; i < min(len(a), len(b)); i++ {
		if a[i] != b[i] {
			return int(a[i]) - int(b[i])
		}
	}
	return len(a) - len(b)
}

// VersionCompare compares two Cassandra versions the way the DataStax Java driver's Version does:
// negative if a < b, zero if equal, positive if a > b ("4.0" equals "4.0.0"; a release sorts after
// its pre-releases; build metadata is ignored). An unparseable version is an error (Java's
// IllegalArgumentException).
//
// Java: ICassandraManagementProxy.versionCompare
func VersionCompare(a, b string) (int, error) {
	va, err := parseVersion(a)
	if err != nil {
		return 0, err
	}
	vb, err := parseVersion(b)
	if err != nil {
		return 0, err
	}
	return va.compareTo(vb), nil
}
