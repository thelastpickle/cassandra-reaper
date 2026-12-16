# Java captures: ClusterResource, ReaperResource, NodeStatsResource.listTokens

`curl -si` output from Java Reaper 5.2.0-SNAPSHOT (this repository) without the `Date` header,
recorded 2026-12-16 against the live setup of `../live.sh` (one Cassandra 4.1.12 node, cluster
`Test Cluster` → `testcluster`, node address 127.0.0.1 as the node reports it). The request of
each file is listed in `go/docs/plans/2026-12-16-rgo-38-api-cluster.md` ("What Java does").
Bodies that depend on the node (host ids, tokens, run ids, dates) are only stable within one
recording: compare them as shapes, not bytes.
