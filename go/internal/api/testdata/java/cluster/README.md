# Java captures: ClusterResource, ReaperResource, NodeStatsResource.listTokens

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`curl -si` output from Java Reaper 5.2.0-SNAPSHOT (this repository) without the `Date` header,
recorded 2026-12-16 against the live setup of `../live.sh` (one Cassandra 4.1.12 node, cluster
`Test Cluster` → `testcluster`, node address 127.0.0.1 as the node reports it). Each file's name says which request it records.
Bodies that depend on the node (host ids, tokens, run ids, dates) are only stable within one
recording: compare them as shapes, not bytes.
