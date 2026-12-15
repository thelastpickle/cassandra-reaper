/*
 * Opens a reaper.db that Go storage has written to (TestJavaDB_roundTrip with
 * REAPER_JAVA_DB_KEEP) and reads every entity through Java's DAOs. Run by
 * "generate.sh verify"; see README.md. Exits 1 on any error. Not part of the Maven build.
 */
package io.cassandrareaper.storage;

import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.RepairRun;
import io.cassandrareaper.core.RepairSchedule;
import io.cassandrareaper.core.RepairSegment;
import io.cassandrareaper.core.RepairUnit;

import java.io.File;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

public final class JavaDbReadBack {

  private JavaDbReadBack() {}

  public static void main(String[] args) {
    int status = 0;
    try {
      run(args);
    } catch (Throwable e) {
      e.printStackTrace();
      status = 1;
    }
    // The storage facade leaves a non-daemon scheduler thread running after stop().
    System.exit(status);
  }

  private static void run(String[] args) {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: JavaDbReadBack <dir containing reaper.db>");
    }
    if (!new File(args[0], "reaper.db").isFile()) {
      throw new IllegalArgumentException("no reaper.db in " + args[0]);
    }
    MemoryStorageFacade storage = new MemoryStorageFacade(args[0]);
    try {
      Collection<Cluster> clusters = storage.getClusterDao().getClusters();
      Set<UUID> unitIds = new HashSet<>();
      int runs = 0;
      int segments = 0;
      RepairRun goRun = null;
      for (Cluster c : clusters) {
        for (RepairRun r : storage.getRepairRunDao().getRepairRunsForCluster(c.getName(), java.util.Optional.empty())) {
          runs++;
          unitIds.add(r.getRepairUnitId());
          Collection<RepairSegment> segs = storage.getRepairSegmentDao().getRepairSegmentsForRun(r.getId());
          segments += segs.size();
          for (RepairSegment s : segs) {
            storage.getRepairSegmentDao().getRepairSegment(r.getId(), s.getId()).get();
          }
          if ("written by Go".equals(r.getCause())) {
            if (segs.size() != 3) {
              throw new IllegalStateException("Go run " + r.getId() + " has " + segs.size() + " segments, want 3");
            }
            goRun = r;
          }
        }
      }
      if (goRun == null) {
        throw new IllegalStateException("the run written by Go is missing");
      }
      Collection<RepairSchedule> schedules = storage.getRepairScheduleDao().getAllRepairSchedules();
      for (RepairSchedule s : schedules) {
        unitIds.add(s.getRepairUnitId());
      }
      for (UUID id : unitIds) {
        RepairUnit u = storage.getRepairUnitDao().getRepairUnit(id);
        if (u == null) {
          throw new IllegalStateException("repair unit " + id + " missing");
        }
      }
      int subscriptions = storage.getEventsDao().getEventSubscriptions().size();
      System.out.printf(
          "read back: %d clusters, %d repair units, %d runs, %d segments, %d schedules, %d subscriptions%n",
          clusters.size(), unitIds.size(), runs, segments, schedules.size(), subscriptions);
    } finally {
      storage.stop();
    }
  }
}
