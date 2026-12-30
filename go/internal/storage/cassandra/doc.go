// Package cassandra is the Cassandra storage layer. It mirrors io.cassandrareaper.storage.cassandra
// and its network subpackage: the driver session built from the cassandra block of the config
// (dropwizard-cassandra's CassandraFactory), Reaper's retry policy, the multi-IP-per-node
// address translator, the schema check and init (MigrationManager and the parts of the
// cassandra-migration library it uses), and the DAOs (io.cassandrareaper.storage.*.Cassandra*Dao).
package cassandra
