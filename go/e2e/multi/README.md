# End to end: several Reapers on Cassandra storage

Several Go Reapers share one keyspace and repair a real cluster together, in each
`datacenterAvailability`: `ALL`, `LOCAL`, `EACH` and `SIDECAR`. [../README.md](../README.md)
describes the other suite: one Reaper with `memory` storage.

## Running it

```sh
cd go
make e2e-multi                                       # build the Go image, then run every mode
make e2e-multi E2E_SKIP_IMAGE=1 E2E_RUN=TestEACH    # one mode, with the image already built
```

Needs Docker with Compose v2 and about 6 GiB of memory for Docker.

| Variable | Effect |
|---|---|
| `E2E_GO_IMAGE`, `E2E_CASSANDRA_IMAGE` | the images, as in the other suite |
| `E2E_KEEP=1` | leave the Cassandra nodes up after the run |
| `E2E_REUSE=1` | keep the nodes and data of an `E2E_KEEP=1` run |
| `E2E_LOGS=<directory>` | write the whole log of each Reaper there (absolute path) |

CI: [`go-e2e.yml`](../../../.github/workflows/go-e2e.yml) runs one job per mode.

## The environment

[compose.yaml](compose.yaml), project `reaper-e2e-multi`: four Cassandra 4.1 nodes with the
Management API, `cassandra-1` and `-2` in `dc1`, `cassandra-3` and `-4` in `dc2`, 4 vnodes each.
They hold the data to repair and Reaper's keyspace (`reaper_db`, 2 replicas per DC), which every
mode starts from scratch: its Reapers start at once and one of them creates the tables.

| Mode | Reapers | What they reach |
|---|---|---|
| `ALL` | `all-1`, `all-2` (and `all-3`, which comes and goes) | every node |
| `LOCAL` | `local-1`, `local-2` | `dc1`: they have no route to the nodes of `dc2` |
| `EACH` | `each-1`, `each-2` | each its own DC, with no route to the other's nodes |
| `SIDECAR` | `sidecar-1` to `-4` | each shares the network of one node, and talks to it at 127.0.0.1 |

The Reapers without a route join the network of a small container that refuses packets to those
nodes, so they never run without that limit.

## The scenarios

Every mode runs those of Java's `ReaperCassandraIT`, `ReaperCassandraEachIT` and
`ReaperCassandraSidecarIT` (`integration_reaper_functionality_http.feature`) that need only what
Go Reaper has. The requests go to the instances in turn, and what one stores is read from all.

| Scenario | What it proves |
|---|---|
| register the cluster | registered once, seen by all; a schedule forbids its deletion, `force` allows it |
| schedules, schedule states | duplicates (204), conflicts (409), `force`; states; deletion |
| list of runs | unfinished runs come first in a limited list |
| full repair | a run with a blacklisted table, to `DONE`. `LOCAL`: only through `dc1`; `EACH`: through both DCs; `SIDECAR`: several instances take part |
| incremental repair | one segment per node, to `DONE`. `LOCAL`: by subrange, as nobody could repair the segments of the nodes of `dc2` |
| two runs at once | a full and an incremental run, pause, resume, purge |
| scheduled run | a due schedule starts exactly one run although every instance has it; a `DONE` segment that is aborted is repaired again |
| percent repaired | collected for every node (`LOCAL`: of `dc1`) |

After each run every segment is `DONE`, and no two segments with a common replica overlap in time.

| Mode | Its own scenarios |
|---|---|
| `ALL` | *instances come and go*: a third Reaper starts and stops twice in the middle of a run. *take over from a killed instance*: `SIGKILL` for the Reaper that holds a segment's locks; the other repairs the segment again once they expire (90 s) and finishes the run |
| `EACH` | a keyspace with replicas in `dc2` only is repaired through `dc2` |
| `SIDECAR` | the cluster registers itself. *each node repairs itself once*: with incremental repair and every node a replica of everything, each segment is repaired by its own node, once (checked in Cassandra's `system_distributed.repair_history` too); the segment of a node whose Reaper is stopped waits for it |

A test fails on any ERROR in a Reaper's log that is not in `expected` ([env_test.go](env_test.go)),
where each has its reason.

**Not ported:** snapshots, diagnostic events and node statistics (Go Reaper does not have them all),
JMX authentication, and the failures of single requests, which the unit tests cover. Java adds two
clusters that do not exist to the list of runs; here the one real cluster has all of them.
