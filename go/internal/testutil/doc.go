// Package testutil holds the leaf test helpers: the injectable clock and Eventually. The fake
// management proxy, fake ClusterFacade and fixtures are in the enginetest subpackage; see
// README.md for the Mockito cheat-sheet. The cassandratest subpackage hands tests a session and
// a fresh keyspace on a real Cassandra node. It has no Java main package counterpart; it plays
// the role of the helpers under src/server/src/test/java/io/cassandrareaper.
package testutil
