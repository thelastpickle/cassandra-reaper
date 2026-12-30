# Java captures of the DAOs

Captured on 2026-12-30 from the Java master jar (commit `86623305`, JDK 17) on a Cassandra 4.1 node
(`make cassandra-up`). `DaoRows.java.txt` drives Java Reaper's own DAO classes on a keyspace created
with `034_init_reaper_db.cql`:

    cp DaoRows.java.txt DaoRows.java && javac -cp <jar> -d . DaoRows.java
    java -Duser.timezone=UTC -cp .:<jar> DaoRows <port> <keyspace>

| File | What |
|---|---|
| `cluster.jsonl`, `repair_unit_v1.jsonl` | the rows Java wrote (`SELECT JSON *`); ids and `nocontact`'s `last_contact` vary |
| `behaviour.txt` | what each call returned or threw |
| `repair_run.jsonl`, `repair_run_by_cluster_v2.jsonl`, `repair_run_by_unit.jsonl` | the rows of `RunRows.java.txt`'s runs; ids vary |
| `run-behaviour.txt` | what each call on the runs returned or threw |

`RunRows.java.txt` does the same for repair runs (`RunRows <port> <keyspace> <directory of the rows>`).
Traced with `nodetool settraceprobability 1`: every batch of `CassandraRepairRunDao` runs at
LOCAL_ONE, although its statements are prepared at QUORUM; the reads of `repair_run` and
`updateRepairRun(run, false)` run at QUORUM, everything else at LOCAL_ONE.
Go runs these batches at QUORUM (decision 2026-12-30), so that the next read sees them.

`ScheduleRows.java.txt` does the same for repair schedules and percent repaired (`ScheduleRows <port>
<keyspace> <directory of the rows>`): `repair_schedule_v1.jsonl`,
`repair_schedule_by_cluster_and_keyspace.jsonl`, `percent_repaired_by_schedule.jsonl` (without `ts`,
the real time) and `schedule-behaviour.txt`. Traced: `repair_schedule_v1` is written and read by id at
QUORUM, everything else at LOCAL_ONE.
