// Package cassandra is the Cassandra storage layer. It mirrors io.cassandrareaper.storage.cassandra
// and its network subpackage: the driver session built from the cassandra block of the config
// (dropwizard-cassandra's CassandraFactory), Reaper's retry policy and the multi-IP-per-node
// address translator.
package cassandra
