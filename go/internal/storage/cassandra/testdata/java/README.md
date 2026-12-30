# A keyspace written by Java Reaper

Captured on 2026-12-30 from the Java master jar (commit `86623305`, JDK 17) on a Cassandra 4.1 node
(`make cassandra-up`). `Fixture.java.txt` stores one of everything through Java's own DAOs: two
clusters, a unit of each kind, a run in every state with a segment in every state, a run without
segments, three schedules, an event subscription and a snapshot.

| File | What |
|---|---|
| `<table>.jsonl` | the rows (`SELECT JSON *`) |
| `api.jsonl` | what a running Java Reaper answered about them |
| `reaper.yaml` | its configuration; the `@NAMES@` are replaced |

The files belong together: the ids change with each capture. To capture again:

    JAVA_HOME=<JDK 17> ./capture.sh <reaper jar> <node container> <CQL port>

Reaper starts on the empty keyspace, before the rows are written: otherwise it would resume the
RUNNING run. `/cluster/<name>` is left out, as it needs the cluster's nodes and marks the cluster
UNREACHABLE without them. `node_metrics_v3` is left out, as Java stores nothing there:
`CassandraMetricsDao.storeMetrics` drops the batch that `BatchStatement.add` returns, and so runs an
empty one.

`internal/api/java_keyspace_test.go` checks that Go answers the same on these rows, that it keeps them
when it writes them back, and, with `REAPER_JAVA_JAR=<reaper jar>`, that Java answers the same on a
keyspace that Go created and filled. CI has no jar and skips the last one: run it before a change to
the Cassandra DAOs or to the schema is merged.

The known difference: Java fails (500, NullPointerException) on the segments of a run that has none;
Go answers an empty list.
