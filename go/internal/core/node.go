package core

// Java field / member          | Go field / member  | Notes
// Node.cluster (Optional<Cluster>) | Node.ClusterName | Only the cluster name and the JMX fields were ever read from the Cluster; JMX is not ported.
// Node.hostname                | Node.Hostname      |
// Node.getClusterName()        | Node.ClusterName   | "" when there is no cluster, as in Java.
// Node.getJmxPort/getJmxCredentials | (dropped)     | JMX is not ported.
// Node.builder()/with()/Builder | (dropped)         | Plain struct literal; the only precondition (hostname non-null) cannot fail in Go.
// Node.toString()              | Node.String()      | hostname@cluster, or hostname when there is no cluster.
// Node.equals/hashCode         | struct ==          | Java compares the whole Cluster; comparing the cluster name is equivalent for identity.

// Node is a host in a cluster.
type Node struct {
	ClusterName string
	Hostname    string
}

// String returns hostname@cluster, or hostname when ClusterName is empty.
func (n Node) String() string {
	if n.ClusterName == "" {
		return n.Hostname
	}
	return n.Hostname + "@" + n.ClusterName
}
