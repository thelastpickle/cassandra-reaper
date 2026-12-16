package view

// Java member                         | Go member          | Notes
// ClusterStatus.name                  | Name               | core.Cluster.Name.
// ClusterStatus.jmxUsername           | JmxUsername        | string. Go has no JMX: callers pass "", as ClusterResource.getCluster does with the HTTP management connection.
// ClusterStatus.jmxPasswordIsSet      | JmxPasswordIsSet   | bool; false, as above. Java's Boolean could be null, Go's never is.
// ClusterStatus.seedHosts             | SeedHosts          | core.Cluster.SeedHosts (sorted; Java: hash order).
// ClusterStatus.repairRuns            | RepairRuns         | A nil slice is written [] (the Java DAOs return empty lists).
// ClusterStatus.repairSchedules       | RepairSchedules    | Same.
// ClusterStatus.nodesStatus           | NodesStatus        | See nodes_status.go.
// ClusterStatus(Cluster, ...)         | NewClusterStatus   |

import (
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// ClusterStatus is the view returned by GET /cluster/{cluster_name}.
type ClusterStatus struct {
	Name             string
	JmxUsername      string
	JmxPasswordIsSet bool
	SeedHosts        []string
	RepairRuns       []RepairRunStatus
	RepairSchedules  []RepairScheduleStatus
	NodesStatus      NodesStatus
}

// NewClusterStatus builds the view of cluster.
//
// Java: ClusterStatus.ClusterStatus
func NewClusterStatus(cluster core.Cluster, jmxUsername string, jmxPasswordIsSet bool, runs []RepairRunStatus, schedules []RepairScheduleStatus, nodes NodesStatus) ClusterStatus {
	return ClusterStatus{
		Name:             cluster.Name,
		JmxUsername:      jmxUsername,
		JmxPasswordIsSet: jmxPasswordIsSet,
		SeedHosts:        nonNil(cluster.SeedHosts),
		RepairRuns:       runs,
		RepairSchedules:  schedules,
		NodesStatus:      nodes,
	}
}

// MarshalJSON writes the properties in Java's order.
func (c ClusterStatus) MarshalJSON() ([]byte, error) {
	o := newObject()
	o.str("name", c.Name)
	o.str("jmx_username", c.JmxUsername)
	o.bool("jmx_password_is_set", c.JmxPasswordIsSet)
	o.strings("seed_hosts", nonNil(c.SeedHosts))
	o.raw("repair_runs", appendArray(nil, c.RepairRuns))
	o.raw("repair_schedules", appendArray(nil, c.RepairSchedules))
	o.raw("nodes_status", c.NodesStatus.appendJSON(nil))
	return o.bytes(), nil
}

// appendArray writes the elements' MarshalJSON output as an array; nil is written [].
func appendArray[T interface{ MarshalJSON() ([]byte, error) }](b []byte, l []T) []byte {
	b = append(b, '[')
	for i, v := range l {
		if i > 0 {
			b = append(b, ',')
		}
		j, _ := v.MarshalJSON() // the view types here never fail
		b = append(b, j...)
	}
	return append(b, ']')
}
