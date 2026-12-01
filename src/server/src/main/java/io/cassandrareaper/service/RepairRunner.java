/*
 * Copyright 2014-2017 Spotify AB
 * Copyright 2016-2019 The Last Pickle Ltd
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.cassandrareaper.service;

import io.cassandrareaper.AppContext;
import io.cassandrareaper.ReaperApplicationConfiguration.DatacenterAvailability;
import io.cassandrareaper.ReaperException;
import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.CompactionStats;
import io.cassandrareaper.core.Node;
import io.cassandrareaper.core.RepairRun;
import io.cassandrareaper.core.RepairSchedule;
import io.cassandrareaper.core.RepairSegment;
import io.cassandrareaper.core.RepairUnit;
import io.cassandrareaper.core.Segment;
import io.cassandrareaper.management.ClusterFacade;
import io.cassandrareaper.management.EndpointSnitchInfoProxy;
import io.cassandrareaper.management.ICassandraManagementProxy;
import io.cassandrareaper.metrics.PrometheusMetricsFilter;
import io.cassandrareaper.storage.IDistributedStorage;
import io.cassandrareaper.storage.repairrun.IRepairRunDao;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static io.cassandrareaper.metrics.MetricNameUtils.cleanId;
import static io.cassandrareaper.metrics.MetricNameUtils.cleanName;

import com.codahale.metrics.Gauge;
import com.codahale.metrics.MetricRegistry;
import com.datastax.oss.driver.api.core.uuid.Uuids;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.cassandra.repair.RepairParallelism;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.joda.time.DateTime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class RepairRunner implements Runnable {

  private static final Logger LOG = LoggerFactory.getLogger(RepairRunner.class);
  private static final ExecutorService METRICS_GRABBER_EXECUTOR = Executors.newFixedThreadPool(10);
  // Threshold over which adaptive schedules will get tuned for more segments.
  private static final int PERCENT_EXTENDED_THRESHOLD = 20;
  // Minimun number of segments per nodes for adaptive schedule auto-tune.
  private static final int MIN_SEGMENTS_PER_NODE_REDUCTION = 16;
  // Segment duration under which adaptive schedules will get a reduction in segments per node.
  private static final int SEGMENT_DURATION_FOR_REDUCTION_THRESHOLD = 5;
  // Upper bound (in minutes) for the segment timeout that adaptive schedules can raise to (7 days).
  static final int MAX_ADAPTIVE_TIMEOUT_MINS = 7 * 24 * 60;

  private final AppContext context;
  private final ClusterFacade clusterFacade;
  private final RepairRunService repairRunService;
  private final UUID repairRunId;
  private final String clusterName;
  private final String metricNameForMillisSinceLastRepairPerKeyspace;
  private final String metricNameForMillisSinceLastRepair;
  private final Cluster cluster;
  private float repairProgress;
  private float segmentsDone;
  private float segmentsTotal;
  private final List<RingRange> localEndpointRanges;
  private final RepairUnit repairUnit;
  private AtomicBoolean isRunning = new AtomicBoolean(false);

  private final IRepairRunDao repairRunDao;

  private RepairRunner(
      AppContext context, UUID repairRunId, ClusterFacade clusterFacade, IRepairRunDao repairRunDao)
      throws ReaperException {
    this(
        context,
        repairRunId,
        clusterFacade,
        repairRunDao,
        RepairRunService.create(context, repairRunDao));
  }

  /**
   * Package-private constructor that accepts an explicit {@link RepairRunService}. Intended for
   * unit tests that need to inject a mock service without a live cluster connection.
   */
  RepairRunner(
      AppContext context,
      UUID repairRunId,
      ClusterFacade clusterFacade,
      IRepairRunDao repairRunDao,
      RepairRunService repairRunService)
      throws ReaperException {

    LOG.debug("Creating RepairRunner for run with ID {}", repairRunId);
    this.context = context;
    this.clusterFacade = clusterFacade;
    this.repairRunService = repairRunService;
    this.repairRunId = repairRunId;
    Optional<RepairRun> repairRun = repairRunDao.getRepairRun(repairRunId);
    assert repairRun.isPresent() : "No RepairRun with ID " + repairRunId + " found from storage";
    this.isRunning.set(repairRun.get().getRunState() == RepairRun.RunState.RUNNING);
    this.cluster = context.storage.getClusterDao().getCluster(repairRun.get().getClusterName());
    repairUnit =
        context.storage.getRepairUnitDao().getRepairUnit(repairRun.get().getRepairUnitId());
    this.clusterName = cluster.getName();

    this.repairRunDao = repairRunDao;

    localEndpointRanges =
        context.config.isInSidecarMode()
            ? clusterFacade.getRangesForLocalEndpoint(cluster, repairUnit.getKeyspaceName())
            : Collections.emptyList();

    String repairUnitClusterName = repairUnit.getClusterName();
    String repairUnitKeyspaceName = repairUnit.getKeyspaceName();

    // below four metric names are duplicated, so monitoring systems can follow per cluster or per
    // cluster and keyspace
    String metricNameForRepairProgressPerKeyspace =
        metricName(
            "repairProgress",
            repairUnitClusterName,
            repairUnitKeyspaceName,
            repairRun.get().getRepairUnitId());

    String metricNameForRepairProgress =
        metricName("repairProgress", repairUnitClusterName, repairRun.get().getRepairUnitId());

    registerMetric(metricNameForRepairProgressPerKeyspace, (Gauge<Float>) () -> repairProgress);
    registerMetric(metricNameForRepairProgress, (Gauge<Float>) () -> repairProgress);
    PrometheusMetricsFilter.ignoreMetric(metricNameForRepairProgress);

    metricNameForMillisSinceLastRepairPerKeyspace =
        metricName(
            "millisSinceLastRepair",
            repairUnitClusterName,
            repairUnitKeyspaceName,
            repairRun.get().getRepairUnitId());

    metricNameForMillisSinceLastRepair =
        metricName(
            "millisSinceLastRepair", repairUnitClusterName, repairRun.get().getRepairUnitId());

    String metricNameForDoneSegmentsPerKeyspace =
        metricName(
            "segmentsDone",
            repairUnitClusterName,
            repairUnitKeyspaceName,
            repairRun.get().getRepairUnitId());

    String metricNameForDoneSegments =
        metricName("segmentsDone", repairUnitClusterName, repairRun.get().getRepairUnitId());

    registerMetric(metricNameForDoneSegmentsPerKeyspace, (Gauge<Float>) () -> segmentsDone);
    registerMetric(metricNameForDoneSegments, (Gauge<Integer>) () -> (int) segmentsDone);
    PrometheusMetricsFilter.ignoreMetric(metricNameForDoneSegments);

    String metricNameForTotalSegmentsPerKeyspace =
        metricName(
            "segmentsTotal",
            repairUnitClusterName,
            repairUnitKeyspaceName,
            repairRun.get().getRepairUnitId());

    String metricNameForTotalSegments =
        metricName("segmentsTotal", repairUnitClusterName, repairRun.get().getRepairUnitId());

    registerMetric(
        metricNameForTotalSegmentsPerKeyspace, (Gauge<Integer>) () -> (int) segmentsTotal);
    registerMetric(metricNameForTotalSegments, (Gauge<Float>) () -> segmentsTotal);
    PrometheusMetricsFilter.ignoreMetric(metricNameForTotalSegments);
  }

  public static RepairRunner create(
      AppContext context, UUID repairRunId, ClusterFacade clusterFacade, IRepairRunDao repairRunDao)
      throws ReaperException {

    return new RepairRunner(context, repairRunId, clusterFacade, repairRunDao);
  }

  static boolean okToRepairSegment(
      boolean allHostsChecked,
      boolean allLocalDcHostsChecked,
      DatacenterAvailability dcAvailability) {

    return allHostsChecked
        || (allLocalDcHostsChecked && DatacenterAvailability.LOCAL == dcAvailability);
  }

  @VisibleForTesting
  String getClusterName() {
    return clusterName;
  }

  private void registerMetric(String metricName, Gauge<?> gauge) {
    if (context.metricRegistry.getMetrics().containsKey(metricName)) {
      context.metricRegistry.remove(metricName);
    }
    context.metricRegistry.register(metricName, gauge);
  }

  boolean isRunning() {
    return isRunning.get();
  }

  UUID getRepairRunId() {
    return repairRunId;
  }

  /** Starts/resumes a repair run that is supposed to run. */
  @Override
  public void run() {
    Thread.currentThread().setName(clusterName + ":" + repairRunId);
    Map<UUID, RepairRunner> currentRunners = context.repairManager.repairRunners;
    // We only want the repair runners that are in RUNNING state for the same cluster
    List<UUID> repairRunIds = RepairRunner.getRunningRepairRunIds(currentRunners, clusterName);

    try {
      Optional<RepairRun> repairRun = repairRunDao.getRepairRun(repairRunId);
      if ((!repairRun.isPresent() || repairRun.get().getRunState().isTerminated())) {
        // this might happen if a run is deleted while paused etc.
        LOG.warn(
            "RepairRun \"{}\" does not exist. Killing RepairRunner for this run instance.",
            repairRunId);
        killAndCleanupRunner();
        return;
      }

      RepairRun.RunState state = repairRun.get().getRunState();
      this.isRunning.set(repairRun.get().getRunState() == RepairRun.RunState.RUNNING);
      LOG.debug("run() called for repair run #{} with run state {}", repairRunId, state);
      switch (state) {
        case NOT_STARTED:
          start();
          break;
        case RUNNING:
          // The number of parallel repairs is bounded to avoid overwhelming nodes.
          // Only the oldest repairs can run if we're over the max limit.
          if (isAllowedToRun(repairRunIds, repairRunId)) {
            startNextSegment();
            // We're updating the node list of the cluster at the start of each new run.
            // Helps keeping up with topology changes.
            updateClusterNodeList();
          } else {
            // There are too many concurrent repairs already and this one hasn't got priority.
            LOG.info(
                "Maximum number of concurrent repairs reached. Repair {} will resume later.",
                repairRunId);
            LOG.info(
                "Current active repair runners: {}",
                repairRunIds.stream()
                    .map(runId -> Pair.of(runId, Uuids.unixTimestamp(runId)))
                    .collect(Collectors.toList()));
            context.repairManager.scheduleRetry(this);
          }
          break;
        case PAUSED:
          context.repairManager.scheduleRetry(this);
          break;
        default:
          throw new IllegalStateException("un-known/implemented state " + state);
      }
    } catch (RuntimeException | ReaperException | InterruptedException e) {
      LOG.error("RepairRun FAILURE, scheduling retry", e);
      context.repairManager.scheduleRetry(this);
    }
    // Adding this here to catch a deadlock
    LOG.debug("run() exiting for repair run #{}", repairRunId);
  }

  @VisibleForTesting
  static List<UUID> getRunningRepairRunIds(
      Map<UUID, RepairRunner> currentRunners, String currentClusterName) {
    return new ArrayList<UUID>(
        currentRunners.entrySet().stream()
            .filter(entry -> entry.getValue().isRunning())
            .filter(entry -> entry.getValue().getClusterName().equals(currentClusterName))
            .map(Entry::getKey)
            .collect(Collectors.toList()));
  }

  @VisibleForTesting
  boolean isAllowedToRun(List<UUID> runningRepairRunIds, UUID currentId) {
    runningRepairRunIds.sort(
        (id1, id2) -> Long.valueOf(Uuids.unixTimestamp(id1)).compareTo(Uuids.unixTimestamp(id2)));
    for (int i = 0; i < context.config.getMaxParallelRepairs(); i++) {
      LOG.debug(
          "Repair run #{} is in the list of running repair runs in position {}",
          runningRepairRunIds.get(i),
          i);
      if (runningRepairRunIds.get(i).equals(currentId)) {
        LOG.debug("Repair run #{} is allowed to run", currentId);
        return true;
      }
    }
    LOG.debug("Repair run #{} is not allowed to run", currentId);
    return false;
  }

  /** Starts the repair run. */
  private void start() throws ReaperException, InterruptedException {
    LOG.info("Repairs for repair run #{} starting", repairRunId);
    synchronized (this) {
      RepairRun repairRun = repairRunDao.getRepairRun(repairRunId).get();
      repairRunDao.updateRepairRun(
          repairRun
              .with()
              .runState(RepairRun.RunState.RUNNING)
              .startTime(DateTime.now())
              .build(repairRun.getId()));
    }

    startNextSegment();
  }

  /**
   * Updates the list of nodes in storage for the cluster that's being repaired.
   *
   * @throws ReaperException Thrown in case the cluster cannot be found in storage
   */
  private void updateClusterNodeList() throws ReaperException {
    Set<String> liveNodes = ImmutableSet.copyOf(clusterFacade.getLiveNodes(cluster));
    Cluster cluster = context.storage.getClusterDao().getCluster(clusterName);
    // Note that the seed hosts only get updated if enableDynamicSeedList is true. This is
    // consistent with the logic in ClusterResource.findClusterWithSeedHost.
    if (context.config.getEnableDynamicSeedList()
        && !cluster.getSeedHosts().equals(liveNodes)
        && !liveNodes.isEmpty()) {
      // Updating storage only if the seed lists has changed
      LOG.info(
          "Updating the seed list for cluster {} as topology changed since the last repair.",
          clusterName);
      context
          .storage
          .getClusterDao()
          .updateCluster(cluster.with().withSeedHosts(liveNodes).build());
    }
  }

  private void endRepairRun() {
    LOG.info("Repairs for repair run #{} done", repairRunId);
    synchronized (this) {
      // if the segment has been removed ignore. should only happen in tests on backends that delete
      // repair segments.
      Optional<RepairRun> repairRun = repairRunDao.getRepairRun(repairRunId);
      if (repairRun.isPresent()) {
        try {
          DateTime repairRunCompleted = DateTime.now();

          // Recompute the segment count before marking DONE so that any topology-change recovery
          // that ran during this repair (and may have been clobbered by a racing stale-copy write
          // from a concurrent pause/intensity update on another Reaper instance) is reflected in
          // the final DONE row.  updateRunSegmentCount() re-reads from the segment DAO, so it is
          // safe to call unconditionally; it is a no-op when the count is already correct.
          updateRunSegmentCount();
          // Re-read after the count update so the DONE write carries the fresh value.
          repairRun = repairRunDao.getRepairRun(repairRunId);
          if (!repairRun.isPresent()) {
            return;
          }

          repairRunDao.updateRepairRun(
              repairRun
                  .get()
                  .with()
                  .runState(RepairRun.RunState.DONE)
                  .endTime(repairRunCompleted)
                  .lastEvent("All done")
                  .build(repairRun.get().getId()));

          context.metricRegistry.remove(metricNameForMillisSinceLastRepairPerKeyspace);
          context.metricRegistry.remove(metricNameForMillisSinceLastRepair);
          PrometheusMetricsFilter.removeIgnoredMetric(metricNameForMillisSinceLastRepair);

          context.metricRegistry.register(
              metricNameForMillisSinceLastRepairPerKeyspace,
              (Gauge<Long>)
                  () -> DateTime.now().getMillis() - repairRunCompleted.toInstant().getMillis());

          context.metricRegistry.register(
              metricNameForMillisSinceLastRepair,
              (Gauge<Long>)
                  () -> DateTime.now().getMillis() - repairRunCompleted.toInstant().getMillis());
          PrometheusMetricsFilter.ignoreMetric(metricNameForMillisSinceLastRepair);
          context
              .metricRegistry
              .counter(
                  MetricRegistry.name(
                      RepairManager.class, "repairDone", RepairRun.RunState.DONE.toString()))
              .inc();

          // Update schedule metrics if this repair was triggered by a schedule
          updateScheduleMetricsIfScheduled(repairRun.get(), repairRunCompleted);

          maybeAdaptRepairSchedule();
          context.schedulingManager.maybeRegisterRepairRunCompleted(repairRun.get());
        } finally {
          killAndCleanupRunner();
        }
      }
    }
  }

  private void maybeScheduleRetryOnError() {
    if (context.config.isScheduleRetryOnError()) {
      // Check if a schedule exists for this keyspace and cluster before rescheduling
      Collection<RepairSchedule> schedulesForKeyspace =
          context
              .storage
              .getRepairScheduleDao()
              .getRepairSchedulesForClusterAndKeyspace(clusterName, repairUnit.getKeyspaceName());
      List<RepairSchedule> repairSchedules =
          schedulesForKeyspace.stream()
              .filter(schedule -> schedule.getRepairUnitId().equals(repairUnit.getId()))
              .collect(Collectors.toList());

      if (!repairSchedules.isEmpty()) {
        // Set precondition that only a single schedule should match
        Preconditions.checkArgument(
            repairSchedules.size() == 1,
            String.format(
                "Update for repair run %s and unit %s "
                    + "should impact a single schedule. %d were found",
                repairRunId, repairUnit.getId(), repairSchedules.size()));
        RepairSchedule scheduleToTune = repairSchedules.get(0);

        int minuteRetryDelay = (int) context.config.getScheduleRetryDelay().toMinutes();
        DateTime nextRepairRun = DateTime.now().plusMinutes(minuteRetryDelay);

        if (nextRepairRun.isBefore(scheduleToTune.getNextActivation())) {
          LOG.debug(
              "Scheduling next repair run at {} for repair schedule {}",
              nextRepairRun,
              scheduleToTune.getId());

          RepairSchedule newSchedule =
              scheduleToTune.with().nextActivation(nextRepairRun).build(scheduleToTune.getId());
          context.storage.getRepairScheduleDao().updateRepairSchedule(newSchedule);
        }
      }
    }
  }

  /**
   * Tune segment timeout and number of segments for adaptive schedules. Checks that the run was
   * triggered by an adaptive schedule and gathers info on the run to apply tunings.
   */
  @VisibleForTesting
  public void maybeAdaptRepairSchedule() {
    Optional<RepairRun> repairRun = repairRunDao.getRepairRun(repairRunId);
    if (repairRun.isPresent() && Boolean.TRUE.equals(repairRun.get().getAdaptiveSchedule())) {
      Collection<RepairSegment> segments =
          context
              .storage
              .getRepairSegmentDao()
              .getSegmentsWithState(repairRunId, RepairSegment.State.DONE);
      int maxSegmentDurationInMins =
          segments.stream()
              .mapToInt(
                  repairSegment ->
                      (int)
                              (repairSegment.getEndTime().getMillis()
                                  - repairSegment.getStartTime().getMillis())
                          / 60_000)
              .max()
              .orElseThrow(NoSuchElementException::new);
      int extendedSegments =
          (int) segments.stream().filter(segment -> segment.getFailCount() > 0).count();
      double percentExtendedSegments =
          ((float) extendedSegments / (float) repairRun.get().getSegmentCount()) * 100.0;
      LOG.info(
          "extendedSegments = {}, total segments = {}, percent extended = {}",
          extendedSegments,
          repairRun.get().getSegmentCount(),
          percentExtendedSegments);
      tuneAdaptiveRepair(percentExtendedSegments, maxSegmentDurationInMins);
    }
  }

  @VisibleForTesting
  void tuneAdaptiveRepair(double percentExtendedSegments, int maxSegmentDuration) {
    LOG.info("Percent extended segments: {}", percentExtendedSegments);
    if (percentExtendedSegments > PERCENT_EXTENDED_THRESHOLD) {
      // Too many segments were extended, meaning that the number of segments is too low
      addSegmentsPerNodeToScheduleForUnit();
    } else if ((int) percentExtendedSegments <= PERCENT_EXTENDED_THRESHOLD
        && percentExtendedSegments >= 1) {
      // The number of extended segments is moderate and timeout should be extended
      raiseTimeoutOfUnit();
    } else if (percentExtendedSegments == 0
        && maxSegmentDuration < SEGMENT_DURATION_FOR_REDUCTION_THRESHOLD) {
      // Segments are being executed very fast so segment count could be lowered
      reduceSegmentsPerNodeToScheduleForUnit();
    }
  }

  @VisibleForTesting
  void reduceSegmentsPerNodeToScheduleForUnit() {
    LOG.debug(
        "Reducing segments per node for adaptive schedule on repair unit {}", repairUnit.getId());
    RepairSchedule scheduleToTune = getScheduleForRun();

    // Reduce segments by decrements of 10%
    int newSegmentCountPerNode =
        (int)
            Math.max(
                MIN_SEGMENTS_PER_NODE_REDUCTION, scheduleToTune.getSegmentCountPerNode() / 1.1);

    // update schedule with new segment per node value
    RepairSchedule newSchedule =
        scheduleToTune
            .with()
            .segmentCountPerNode(newSegmentCountPerNode)
            .build(scheduleToTune.getId());
    context.storage.getRepairScheduleDao().updateRepairSchedule(newSchedule);
  }

  /**
   * Segment timeout in milliseconds. A zero or negative timeout stored on the unit would make every
   * segment time out immediately, so fall back to hangingRepairTimeoutMins in that case.
   */
  @VisibleForTesting
  long getSegmentTimeoutMillis() {
    int timeoutMins =
        repairUnit.getTimeout() > 0
            ? repairUnit.getTimeout()
            : context.config.getHangingRepairTimeoutMins();
    return TimeUnit.MINUTES.toMillis(timeoutMins);
  }

  @VisibleForTesting
  void raiseTimeoutOfUnit() {
    // Double the timeout, with a floor of hangingRepairTimeoutMins and
    // ceiling of MAX_ADAPTIVE_TIMEOUT_MINS

    int newTimeout =
        Math.max(
            (int) Math.min(repairUnit.getTimeout() * 2L, MAX_ADAPTIVE_TIMEOUT_MINS),
            context.config.getHangingRepairTimeoutMins());

    // Build updated repair unit
    RepairUnit updatedUnit = repairUnit.with().timeout(newTimeout).build(repairUnit.getId());

    // update unit with new timeout
    context.storage.getRepairUnitDao().updateRepairUnit(updatedUnit);
  }

  @VisibleForTesting
  void addSegmentsPerNodeToScheduleForUnit() {
    LOG.debug(
        "Adding segments per node for adaptive schedule on repair unit {}", repairUnit.getId());
    RepairSchedule scheduleToTune = getScheduleForRun();

    // Reduce segments by increments of 20%
    int newSegmentCountPerNode =
        (int)
            Math.max(
                MIN_SEGMENTS_PER_NODE_REDUCTION, scheduleToTune.getSegmentCountPerNode() * 1.2);

    // update schedule with new segment per node value
    RepairSchedule newSchedule =
        scheduleToTune
            .with()
            .segmentCountPerNode(newSegmentCountPerNode)
            .build(scheduleToTune.getId());
    context.storage.getRepairScheduleDao().updateRepairSchedule(newSchedule);
  }

  private RepairSchedule getScheduleForRun() {
    // find schedule
    Collection<RepairSchedule> schedulesForKeyspace =
        context
            .storage
            .getRepairScheduleDao()
            .getRepairSchedulesForClusterAndKeyspace(clusterName, repairUnit.getKeyspaceName());
    List<RepairSchedule> schedulesToTune =
        schedulesForKeyspace.stream()
            .filter(schedule -> schedule.getRepairUnitId().equals(repairUnit.getId()))
            .collect(Collectors.toList());

    // Set precondition that only a single schedule should match
    Preconditions.checkArgument(
        schedulesToTune.size() == 1,
        String.format(
            "Update for repair run %s and unit %s "
                + "should impact a single schedule. %d were found",
            repairRunId, repairUnit.getId(), schedulesToTune.size()));

    return schedulesToTune.get(0);
  }

  /** Get the next segment and repair it. If there is none, we're done. */
  private void startNextSegment() throws ReaperException, InterruptedException {
    boolean scheduleRetry = true;

    // We want to know whether a repair was started,
    // so that a rescheduling of this runner will happen.
    boolean repairStarted = false;

    // We have an empty slot, so let's start new segment runner if possible.
    // When in sidecar mode, filter on ranges that the local node is a replica for only.
    LOG.info("Attempting to run new segment...");
    List<RepairSegment> nextRepairSegments =
        context.config.isInSidecarMode()
            ? ((IDistributedStorage) context.storage)
                .getNextFreeSegmentsForRanges(repairRunId, localEndpointRanges)
            : context.storage.getRepairSegmentDao().getNextFreeSegments(repairRunId);
    // Shuffle the list of segments
    Collections.shuffle(nextRepairSegments);
    LOG.debug("Next repair segments: {}", nextRepairSegments.size());
    Optional<RepairSegment> nextRepairSegment = Optional.empty();
    final Collection<String> potentialReplicas = new HashSet<>();
    for (RepairSegment segment : nextRepairSegments) {
      final boolean nonSubrangeIncremental =
          repairUnit.getIncrementalRepair() && !repairUnit.getSubrangeIncrementalRepair();
      // Non-subrange incremental segments hold all of a node's ranges, which have different
      // replica sets and cannot be validated as one; only the base range's replicas are used.
      Segment segmentForReplicas =
          nonSubrangeIncremental
              ? Segment.builder().withTokenRange(segment.getTokenRange().getBaseRange()).build()
              : segment.getTokenRange();
      Map<String, String> potentialReplicaMap =
          this.repairRunService.getDCsByNodeForRepairSegment(
              cluster, segmentForReplicas, repairUnit.getKeyspaceName(), repairUnit);
      if (nonSubrangeIncremental) {
        Map<String, String> endpointHostIdMap = clusterFacade.getEndpointToHostId(cluster);
        if (segment.getHostID() == null) {
          throw new ReaperException(
              String.format("No host ID for repair segment %s", segment.getId().toString()));
        }
        endpointHostIdMap.entrySet().stream()
            .filter(entry -> entry.getValue().equals(segment.getHostID().toString()))
            .forEach(entry -> potentialReplicas.add(entry.getKey()));
      } else {
        potentialReplicas.addAll(potentialReplicaMap.keySet());
      }
      if (potentialReplicas.isEmpty()) {
        LOG.debug("No potential replicas for segment {}: {}", segment.getId(), potentialReplicas);
        failRepairDueToOutdatedSegment(segment.getId(), segment.getTokenRange());
      }
      LOG.debug("Potential replicas for segment {}: {}", segment.getId(), potentialReplicas);
      ICassandraManagementProxy coordinator = clusterFacade.connect(cluster, potentialReplicas);
      if (nodesReadyForNewRepair(coordinator, segment, potentialReplicaMap, repairRunId)) {
        LOG.debug("Ready for segment {}: {}", segment.getId(), potentialReplicas);
        nextRepairSegment = Optional.of(segment);
        break;
      } else {
        LOG.debug("Not ready for segment {}: {}", segment.getId(), potentialReplicas);
        Set<UUID> lockedSegments = context.storage.getLockedSegmentsForRun(repairRunId);
        LOG.debug("Locked segments for run {}: {}", repairRunId, lockedSegments);
      }
    }
    if (!nextRepairSegment.isPresent()) {
      String msg =
          "All nodes are busy or have too many pending compactions for the remaining candidate segments.";
      LOG.info(msg);
      updateLastEvent(msg);
    } else {
      LOG.info("Next segment to run : {}", nextRepairSegment.get().getId());
      scheduleRetry =
          repairSegment(
              nextRepairSegment.get().getId(),
              nextRepairSegment.get().getTokenRange(),
              potentialReplicas);
      if (scheduleRetry) {
        segmentsTotal =
            context.storage.getRepairSegmentDao().getSegmentAmountForRepairRun(repairRunId);
        repairStarted = true;
      }
    }

    if (!repairStarted) {
      segmentsDone =
          context
              .storage
              .getRepairSegmentDao()
              .getSegmentAmountForRepairRunWithState(repairRunId, RepairSegment.State.DONE);
      segmentsTotal =
          context.storage.getRepairSegmentDao().getSegmentAmountForRepairRun(repairRunId);

      LOG.info("Repair amount done {}", segmentsDone);
      repairProgress = segmentsDone / segmentsTotal;

      if (segmentsDone == segmentsTotal) {
        endRepairRun();
        scheduleRetry = false;
      }
    } else {
      segmentsDone =
          context
              .storage
              .getRepairSegmentDao()
              .getSegmentAmountForRepairRunWithState(repairRunId, RepairSegment.State.DONE);
    }

    if (scheduleRetry) {
      context.repairManager.scheduleRetry(this);
    }
  }

  Pair<String, Callable<Optional<CompactionStats>>> getNodeMetrics(
      String node, String localDc, String nodeDc) {

    return Pair.of(
        node,
        () -> {
          LOG.debug("getMetricsForHost {} / {} / {}", node, localDc, nodeDc);
          CompactionStats activeCompactions =
              clusterFacade.listActiveCompactions(
                  Node.builder().withCluster(cluster).withHostname(node).build());

          return Optional.ofNullable(activeCompactions);
        });
  }

  private boolean nodesReadyForNewRepair(
      ICassandraManagementProxy coordinator,
      RepairSegment segment,
      Map<String, String> dcByNode,
      UUID segmentId)
      throws ReaperException {

    Collection<String> nodes = getNodesInvolvedInSegment(dcByNode);
    LOG.debug("Nodes involved in segment {}: {}", segmentId, nodes);
    String dc = EndpointSnitchInfoProxy.create(coordinator).getDataCenter();
    boolean requireAllHostMetrics =
        DatacenterAvailability.LOCAL != context.config.getDatacenterAvailability();
    boolean allLocalDcHostsChecked = true;
    boolean allHostsChecked = true;
    Set<String> unreachableNodes = Sets.newHashSet();

    List<Pair<String, Future<Optional<CompactionStats>>>> nodeMetricsTasks =
        nodes.stream()
            .map(
                node ->
                    getNodeMetrics(
                        node,
                        dc != null ? dc : "",
                        dcByNode.get(node) != null ? dcByNode.get(node) : ""))
            .map(pair -> Pair.of(pair.getLeft(), METRICS_GRABBER_EXECUTOR.submit(pair.getRight())))
            .collect(Collectors.toList());

    for (Pair<String, Future<Optional<CompactionStats>>> pair : nodeMetricsTasks) {
      try {
        Optional<CompactionStats> result = pair.getRight().get();
        if (result.isPresent()) {
          CompactionStats metrics = result.get();
          Optional<Integer> pendingCompactions = metrics.getPendingCompactions();
          if (pendingCompactions.isPresent()
              && pendingCompactions.get() > context.config.getMaxPendingCompactions()) {
            String msg =
                String.format(
                    "postponed repair segment %s because of too many pending compactions (%s > %s) on host %s",
                    segmentId,
                    pendingCompactions,
                    context.config.getMaxPendingCompactions(),
                    pair.getLeft());

            updateLastEvent(msg);
            return false;
          }

          continue;
        }
      } catch (InterruptedException | ExecutionException e) {
        LOG.info("Failed grabbing metrics from {}", pair.getLeft(), e);
      }
      allHostsChecked = false;
      if (dcByNode.get(pair.getLeft()).equals(dc)) {
        allLocalDcHostsChecked = false;
      }
      if (requireAllHostMetrics || dcByNode.get(pair.getLeft()).equals(dc)) {
        unreachableNodes.add(pair.getLeft());
      }
    }

    if (okToRepairSegment(
        allHostsChecked, allLocalDcHostsChecked, context.config.getDatacenterAvailability())) {
      LOG.debug(
          "Ok to repair segment '{}' on repair run with id '{}'",
          segment.getId(),
          segment.getRunId());
      return true;
    } else {
      LOG.debug("Couldn't get metrics for hosts {}, will retry later", unreachableNodes);
      String msg =
          String.format(
              "Postponed repair segment %s on repair run with id %s because we couldn't get %shosts metrics on %s",
              segment.getId(),
              segment.getRunId(),
              (requireAllHostMetrics ? "" : "datacenter "),
              StringUtils.join(unreachableNodes, ' '));

      updateLastEvent(msg);
      return false;
    }
  }

  private Collection<String> getNodesInvolvedInSegment(Map<String, String> dcByNode) {
    Set<String> datacenters = repairUnit.getDatacenters();

    return dcByNode.keySet().stream()
        .filter(node -> datacenters.isEmpty() || datacenters.contains(dcByNode.get(node)))
        .collect(Collectors.toList());
  }

  /**
   * Start the repair of a segment.
   *
   * @param segmentId id of the segment to repair.
   * @param segment token range of the segment to repair.
   * @return Boolean indicating whether rescheduling next run is needed.
   * @throws ReaperException any runtime exception we caught in the execution
   */
  private boolean repairSegment(
      final UUID segmentId, Segment segment, Collection<String> segmentReplicas)
      throws InterruptedException, ReaperException {

    RepairRun repairRun;
    final UUID unitId;
    final double intensity;
    final RepairParallelism validationParallelism;
    {
      repairRun = repairRunDao.getRepairRun(repairRunId).get();
      unitId = repairRun.getRepairUnitId();
      intensity = repairRun.getIntensity();
      validationParallelism = repairRun.getRepairParallelism();

      int amountDone =
          context
              .storage
              .getRepairSegmentDao()
              .getSegmentAmountForRepairRunWithState(repairRunId, RepairSegment.State.DONE);
      repairProgress = (float) amountDone / repairRun.getSegmentCount();
    }

    RepairUnit repairUnit = context.storage.getRepairUnitDao().getRepairUnit(unitId);
    repairRun = fixMissingRepairRunTables(repairRun, repairUnit);
    String keyspace = repairUnit.getKeyspaceName();
    LOG.debug("preparing to repair segment {} on run with id {}", segmentId, repairRunId);

    List<String> potentialCoordinators = Lists.newArrayList();
    if (!repairUnit.getIncrementalRepair() || repairUnit.getSubrangeIncrementalRepair()) {
      // full repair or subrange incremental
      try {
        potentialCoordinators =
            filterPotentialCoordinatorsByDatacenters(
                repairUnit.getDatacenters(),
                clusterFacade.tokenRangeToEndpoint(cluster, keyspace, segment));

      } catch (RuntimeException e) {
        LOG.warn("Couldn't get token ranges from coordinator", e);
        return true;
      }
      if (potentialCoordinators.isEmpty()) {
        failRepairDueToOutdatedSegment(segmentId, segment);
        return false;
      }
    } else {
      // Add random sleep time to avoid one Reaper instance locking all others during multi DC
      // incremental repairs
      Thread.sleep(ThreadLocalRandom.current().nextInt(10, 100) * 100);
      Optional<RepairSegment> rs =
          context.storage.getRepairSegmentDao().getRepairSegment(repairRunId, segmentId);
      if (rs.isPresent()) {
        potentialCoordinators.addAll(segmentReplicas);
      } else {
        // the segment has been removed. should only happen in tests on backends that delete repair
        // segments.
        return false;
      }
    }

    try {
      SegmentRunner segmentRunner =
          SegmentRunner.create(
              context,
              clusterFacade,
              segmentId,
              potentialCoordinators,
              getSegmentTimeoutMillis(),
              intensity,
              validationParallelism,
              clusterName,
              repairUnit,
              repairRun.getTables(),
              this);

      ListenableFuture<?> segmentResult = context.repairManager.submitSegment(segmentRunner);
      Futures.addCallback(
          segmentResult,
          new FutureCallback<Object>() {
            @Override
            public void onSuccess(Object ignored) {
              handleResult(segmentId);
            }

            @Override
            public void onFailure(Throwable throwable) {
              LOG.error("Executing SegmentRunner failed", throwable);
            }
          },
          MoreExecutors.directExecutor());
    } catch (ReaperException ex) {
      LOG.error("Executing SegmentRunner failed", ex);
    }

    return true;
  }

  private synchronized void failRepairDueToOutdatedSegment(UUID segmentId, Segment segment) {
    // This segment has a faulty token range possibly due to an additive change in cluster topology
    // during repair. Try to handle topology change before aborting.
    LOG.warn(
        "Segment #{} is faulty, no potential coordinators for range: {}",
        segmentId,
        segment.toString());

    // Try to handle topology change by splitting the segment
    try {
      if (detectAndHandleTopologyChange(segmentId, segment)) {
        LOG.info(
            "Successfully handled topology change for segment #{}, repair will continue",
            segmentId);
        return; // Topology change handled, don't fail the repair
      }
    } catch (RuntimeException e) {
      LOG.error("Runtime error handling topology change for segment #{}", segmentId, e);
      // Fall through to original failure behavior
    }

    // If topology change handling failed or wasn't applicable, abort the repair run
    LOG.warn("Aborting repair run {} due to segment #{} failure", repairRunId, segmentId);

    // If the segment has been removed, ignore. Should only happen in tests on backends
    // that delete repair segments.
    Optional<RepairRun> repairRun = repairRunDao.getRepairRun(repairRunId);
    if (repairRun.isPresent()) {
      try {
        repairRunDao.updateRepairRun(
            repairRunDao
                .getRepairRun(repairRunId)
                .get()
                .with()
                .runState(RepairRun.RunState.ERROR)
                .lastEvent(String.format("No coordinators for range %s", segment))
                .endTime(DateTime.now())
                .build(repairRunId));

        context
            .metricRegistry
            .counter(
                MetricRegistry.name(
                    RepairManager.class, "repairDone", RepairRun.RunState.ERROR.toString()))
            .inc();

        maybeScheduleRetryOnError();
      } finally {
        killAndCleanupRunner();
      }
    }
  }

  /**
   * Detects if a segment failure is due to topology changes and handles it by splitting the
   * segment.
   *
   * @param segmentId the ID of the failed segment
   * @param segmentTokenRange the token range of the failed segment
   * @return true if topology change was detected and handled successfully, false otherwise
   */
  private boolean detectAndHandleTopologyChange(UUID segmentId, Segment segmentTokenRange) {
    LOG.info(
        "Detecting topology change for segment #{} with range {}", segmentId, segmentTokenRange);

    // Incremental (non sub-range) repairs are pinned to a segment's hostID, which replacement
    // segments cannot inherit meaningfully. Do not guess one: skip recovery.
    if (repairUnit.getIncrementalRepair() && !repairUnit.getSubrangeIncrementalRepair()) {
      LOG.warn(
          "Topology change recovery is not supported for incremental repair runs, "
              + "not splitting segment #{}",
          segmentId);
      return false;
    }

    try {
      // Get the original segment from storage
      Optional<RepairSegment> originalSegmentOpt =
          context.storage.getRepairSegmentDao().getRepairSegment(repairRunId, segmentId);

      if (!originalSegmentOpt.isPresent()) {
        LOG.warn("Original segment #{} not found in storage", segmentId);
        return false;
      }

      RepairSegment originalSegment = originalSegmentOpt.get();

      // Compute replacement segments based on CURRENT topology
      // This will split the segment using current ring token boundaries
      List<RepairSegment> replacementSegments =
          computeReplacementSegments(originalSegment, segmentTokenRange);

      if (replacementSegments.isEmpty()) {
        LOG.warn("No replacement segments computed for segment #{}", segmentId);
        return false;
      }

      // If the computed replacements exactly match the original segment's token ranges, then
      // topology hasn't changed in a way that would help. This covers segments with a single
      // token range as well as coalesced segments with several token ranges.
      if (rangesUnchanged(segmentTokenRange.getTokenRanges(), replacementSegments)) {
        LOG.info(
            "Segment #{} ranges unchanged after topology split, not a topology change", segmentId);
        return false;
      }

      LOG.info(
          "Computed {} replacement segments for segment #{}, validating each has coordinators",
          replacementSegments.size(),
          segmentId);

      // Validate that EACH replacement segment has valid coordinators
      // This is critical - we must not create segments that will also fail.
      // The computed topology is carried onto the replacement as its replicas, since node locking
      // and busy-host checks rely on segment.getReplicas().
      List<RepairSegment> replacementsWithReplicas = new ArrayList<>();
      for (RepairSegment replacement : replacementSegments) {
        Segment replacementRange =
            Segment.builder()
                .withTokenRange(
                    new RingRange(replacement.getStartToken(), replacement.getEndToken()))
                .build();

        Map<String, String> replacementTopology =
            repairRunService.getDCsByNodeForRepairSegment(
                cluster, replacementRange, repairUnit.getKeyspaceName(), repairUnit);

        if (replacementTopology.isEmpty()) {
          LOG.warn(
              "Replacement segment range [{}, {}) has no valid coordinators, cannot split segment #{}",
              replacement.getStartToken(),
              replacement.getEndToken(),
              segmentId);
          return false;
        }

        Segment replacementWithReplicas =
            Segment.builder()
                .withTokenRange(
                    new RingRange(replacement.getStartToken(), replacement.getEndToken()))
                .withReplicas(replacementTopology)
                .build();
        replacementsWithReplicas.add(
            RepairSegment.builder(replacementWithReplicas, replacement.getRepairUnitId())
                .withRunId(replacement.getRunId())
                .withState(RepairSegment.State.NOT_STARTED)
                .build());
      }

      LOG.info("All {} replacement segments have valid coordinators", replacementSegments.size());

      // Create-first approach: create all replacement segments before retiring original.
      // Pass originalSegment so the idempotency lookup can exclude it by id.
      List<RepairSegment> createdSegments =
          createMissingReplacementSegments(replacementsWithReplicas, originalSegment);

      LOG.info("Created {} new replacement segments", createdSegments.size());

      // Verify that replacement segments fully cover the original range
      if (!verifyCompleteCoverage(originalSegment, createdSegments)) {
        LOG.error("Replacement segments do not fully cover original segment #{}", segmentId);
        return false;
      }

      // Retire the original segment by marking it DONE.
      // If the conditional update is lost (returns false) re-read the segment: another instance
      // may have already retired it. If it is DONE we can safely proceed; any other state means
      // a genuine conflict and we should not continue.
      boolean retired = retireOriginalSegment(originalSegment);

      if (retired) {
        LOG.info("Successfully retired original segment #{} after topology change", segmentId);
        updateRunSegmentCount();
        return true;
      }

      // LWT lost — check whether the segment is already DONE (concurrent retirement)
      Optional<RepairSegment> reRead =
          context.storage.getRepairSegmentDao().getRepairSegment(repairRunId, segmentId);
      if (reRead.isPresent() && reRead.get().getState() == RepairSegment.State.DONE) {
        LOG.info(
            "Segment #{} was already DONE (concurrent retirement); topology change handled",
            segmentId);
        updateRunSegmentCount();
        return true;
      }
      if (LOG.isWarnEnabled()) {
        LOG.warn(
            "Failed to retire original segment #{}: state is {}",
            segmentId,
            reRead.map(s -> s.getState().toString()).orElse("not found"));
      }
      return false;
    } catch (ReaperException e) {
      LOG.error("Reaper error detecting/handling topology change for segment #{}", segmentId, e);
      return false;
    } catch (RuntimeException e) {
      LOG.error(
          "Unexpected runtime error detecting/handling topology change for segment #{}",
          segmentId,
          e);
      return false;
    }
  }

  /**
   * Computes replacement segments for an original segment based on current topology.
   *
   * <p>A segment can contain multiple coalesced token ranges (see {@link
   * Segment#getTokenRanges()}), so every original range from {@code segmentTokenRange} is split
   * independently using the current ring token boundaries. The resulting replacement segments are
   * never coalesced back together in this recovery path: each replacement carries exactly one token
   * range, which keeps per-range coverage verification simple and correct.
   *
   * @param originalSegment the original segment to replace
   * @param segmentTokenRange the token range(s) of the segment
   * @return list of replacement segments covering every original range
   */
  private List<RepairSegment> computeReplacementSegments(
      RepairSegment originalSegment, Segment segmentTokenRange) {

    LOG.info("Computing replacement segments for original segment #{}", originalSegment.getId());

    List<RepairSegment> replacements = new ArrayList<>();

    try {
      // Get current ring tokens from the cluster. Copy into a mutable list: the JMX proxy
      // returns a read-only Lists.transform view, and the list is sorted in place below.
      List<BigInteger> ringTokens = new ArrayList<>(clusterFacade.getTokens(cluster));

      if (ringTokens.isEmpty()) {
        LOG.warn("No ring tokens available from cluster");
        return replacements;
      }

      // Sort ring tokens
      Collections.sort(ringTokens);

      // Process every original token range independently so that segments with multiple
      // coalesced ranges are fully covered by the replacements, not just the base range.
      for (RingRange originalRange : segmentTokenRange.getTokenRanges()) {
        replacements.addAll(splitTokenRange(originalRange, ringTokens, originalSegment));
      }

      LOG.info(
          "Computed {} replacement segments across {} original token range(s)",
          replacements.size(),
          segmentTokenRange.getTokenRanges().size());

    } catch (ReaperException e) {
      LOG.error("Reaper error computing replacement segments", e);
    } catch (RuntimeException e) {
      LOG.error("Runtime error computing replacement segments", e);
    }

    return replacements;
  }

  /**
   * Splits a single original token range into replacement segments using the current ring token
   * boundaries. Each replacement segment carries exactly one token range (coalescing is disabled
   * for this recovery path).
   *
   * @param originalRange the original token range to split
   * @param sortedRingTokens the sorted list of current ring tokens
   * @param originalSegment the original segment being replaced, used for run/unit metadata
   * @return list of replacement segments covering {@code originalRange}
   */
  private List<RepairSegment> splitTokenRange(
      RingRange originalRange, List<BigInteger> sortedRingTokens, RepairSegment originalSegment) {

    List<RepairSegment> replacements = new ArrayList<>();

    BigInteger startToken = originalRange.getStart();
    BigInteger endToken = originalRange.getEnd();

    LOG.debug("Original token range: [{}, {})", startToken, endToken);

    // Collect all split tokens: start + internal ring tokens + end
    List<BigInteger> splitTokens = new ArrayList<>();
    splitTokens.add(startToken);

    for (BigInteger token : sortedRingTokens) {
      if (isTokenInRange(token, startToken, endToken)) {
        splitTokens.add(token);
      }
    }

    splitTokens.add(endToken);

    // Remove duplicates
    splitTokens = splitTokens.stream().distinct().collect(Collectors.toCollection(ArrayList::new));

    // Sort by ring distance from start (handles both normal and wrap-around ranges)
    splitTokens.sort(Comparator.comparing(token -> ringDistanceFromStart(token, startToken)));

    LOG.info(
        "Found {} boundary tokens for splitting range [{}, {})",
        splitTokens.size(),
        startToken,
        endToken);

    // Create replacement segments for each consecutive pair
    for (int i = 0; i < splitTokens.size() - 1; i++) {
      BigInteger subStart = splitTokens.get(i);
      BigInteger subEnd = splitTokens.get(i + 1);

      // Skip zero-length ranges
      if (subStart.equals(subEnd)) {
        LOG.debug("Skipping zero-length range [{}, {})", subStart, subEnd);
        continue;
      }

      RingRange subRange = new RingRange(subStart, subEnd);
      // Coalescing is intentionally disabled here: each replacement segment gets its own single
      // token range so coverage of every original range can be verified independently.
      Segment subSegment = Segment.builder().withTokenRange(subRange).build();

      RepairSegment replacement =
          RepairSegment.builder(subSegment, originalSegment.getRepairUnitId())
              .withRunId(originalSegment.getRunId())
              .withState(RepairSegment.State.NOT_STARTED)
              .build();

      replacements.add(replacement);

      LOG.debug("Created replacement segment for range [{}, {})", subStart, subEnd);
    }

    return replacements;
  }

  /**
   * Checks whether the computed replacement ranges are identical to the original segment's token
   * ranges, meaning the topology split did not actually change anything worth applying. Handles
   * segments with a single token range as well as coalesced segments with several ranges, including
   * wrap-around ranges where numeric start-token ordering is not meaningful.
   *
   * @param originalRanges the original segment's token ranges
   * @param replacementSegments the computed replacement segments
   * @return true if the replacement ranges exactly match the original ranges
   */
  private boolean rangesUnchanged(
      List<RingRange> originalRanges, List<RepairSegment> replacementSegments) {
    if (originalRanges.size() != replacementSegments.size()) {
      return false;
    }

    // Compare as sets of (start, end) pairs to avoid ordering issues with wrap-around ranges
    // whose numeric start values cannot be sorted into a meaningful ring-consistent order.
    Set<String> originalKeys =
        originalRanges.stream()
            .map(r -> r.getStart() + ":" + r.getEnd())
            .collect(Collectors.toSet());

    Set<String> replacementKeys =
        replacementSegments.stream()
            .map(seg -> seg.getStartToken() + ":" + seg.getEndToken())
            .collect(Collectors.toSet());

    return originalKeys.equals(replacementKeys);
  }

  // Murmur3Partitioner token bounds for ring distance calculations
  private static final BigInteger MURMUR3_MIN_TOKEN = BigInteger.valueOf(Long.MIN_VALUE);
  private static final BigInteger MURMUR3_MAX_TOKEN = BigInteger.valueOf(Long.MAX_VALUE);

  /** Checks if a token falls within a given range, handling wrap-around. */
  private boolean isTokenInRange(BigInteger token, BigInteger start, BigInteger end) {
    if (start.compareTo(end) < 0) {
      // Normal range (no wrap-around)
      return token.compareTo(start) > 0 && token.compareTo(end) < 0;
    } else {
      // Wrap-around range
      return token.compareTo(start) > 0 || token.compareTo(end) < 0;
    }
  }

  /**
   * Calculates the ring distance from start token to target token, treating the ring as circular.
   * This is used to order tokens by their position in ring traversal order starting from start.
   *
   * @param token the token to measure distance to
   * @param start the starting token
   * @return the ring distance from start to token
   */
  private BigInteger ringDistanceFromStart(BigInteger token, BigInteger start) {
    if (token.compareTo(start) >= 0) {
      // Token is after start in numeric order, distance is simple subtraction
      return token.subtract(start);
    }
    // Token is before start numerically, so it wraps around the ring
    // Distance = (token - MIN) + (MAX - start) + 1
    return token
        .subtract(MURMUR3_MIN_TOKEN)
        .add(MURMUR3_MAX_TOKEN.subtract(start))
        .add(BigInteger.ONE);
  }

  /**
   * Creates missing replacement segments, checking for existing segments to ensure idempotency.
   *
   * <p>If any segment cannot be created or fetched, a {@link RuntimeException} is thrown
   * immediately. A partial replacement set must not be returned: the caller relies on the returned
   * list to verify complete coverage of the original range before retiring it, so silently
   * continuing after a failure would leave the repair in an inconsistent state.
   *
   * <p>If the idempotency lookup returns the original segment itself (its base range matches one of
   * the replacement ranges), a new segment is created instead. Reusing the original as a
   * replacement would retire it to DONE and skip that token range entirely.
   *
   * @param replacementSegments the list of replacement segments to create
   * @param originalSegment the segment being replaced; used to prevent it being reused by id
   * @return list of actually created (or already-existing) segments, one per input segment
   * @throws RuntimeException if any segment creation or post-create fetch fails
   */
  private List<RepairSegment> createMissingReplacementSegments(
      List<RepairSegment> replacementSegments, RepairSegment originalSegment)
      throws RuntimeException {

    List<RepairSegment> createdSegments = new ArrayList<>();

    for (RepairSegment replacement : replacementSegments) {
      // Check if a segment with this token range already exists (idempotency). The original
      // segment is ignored: its base range may equal this replacement's range, and reusing it
      // would retire it to DONE and leave that range unrepaired.
      Optional<RepairSegment> existing = findSegmentByRangeExcluding(replacement, originalSegment);

      if (existing.isPresent()) {
        LOG.debug(
            "Replacement segment for range [{}, {}) already exists with ID {}",
            replacement.getStartToken(),
            replacement.getEndToken(),
            existing.get().getId());
        createdSegments.add(existing.get());
      } else {
        // Create new segment using the DAO interface method
        RepairSegment.Builder builder =
            RepairSegment.builder(replacement.getTokenRange(), replacement.getRepairUnitId())
                .withRunId(replacement.getRunId())
                .withState(RepairSegment.State.NOT_STARTED);

        Collection<RepairSegment.Builder> builders = Collections.singletonList(builder);
        context.storage.getRepairSegmentDao().addRepairSegments(builders, replacement.getRunId());

        LOG.info(
            "Created new replacement segment for range [{}, {})",
            replacement.getStartToken(),
            replacement.getEndToken());

        // Fetch the created segment to get its ID; absence here means the write did not land.
        Optional<RepairSegment> created = findSegmentByRangeExcluding(replacement, originalSegment);

        if (!created.isPresent()) {
          throw new IllegalStateException(
              String.format(
                  "Replacement segment for range [%s, %s) was not found after creation",
                  replacement.getStartToken(), replacement.getEndToken()));
        }
        createdSegments.add(created.get());
      }
    }

    return createdSegments;
  }

  /**
   * Finds a segment of the run with the same repair unit and base token range as {@code
   * replacement}, ignoring {@code originalSegment}. {@code getRepairSegmentByTokenRange} cannot be
   * used for this because it returns the first match, which may be the original.
   */
  private Optional<RepairSegment> findSegmentByRangeExcluding(
      RepairSegment replacement, RepairSegment originalSegment) {
    return context
        .storage
        .getRepairSegmentDao()
        .getRepairSegmentsForRun(replacement.getRunId())
        .stream()
        .filter(seg -> seg.getRepairUnitId().equals(replacement.getRepairUnitId()))
        .filter(seg -> seg.getStartToken().equals(replacement.getStartToken()))
        .filter(seg -> seg.getEndToken().equals(replacement.getEndToken()))
        .filter(seg -> !seg.getId().equals(originalSegment.getId()))
        .findFirst();
  }

  /**
   * Verifies that replacement segments fully cover the original segment's token range(s).
   *
   * <p>A segment can be coalesced from multiple token ranges (see {@link
   * Segment#getTokenRanges()}). Coverage is verified independently for every original range so that
   * splitting only the base range can no longer skip tokens belonging to other coalesced ranges.
   *
   * <p>Two additional sanity checks are applied to each replacement:
   *
   * <ul>
   *   <li>Any replacement whose id equals the original's id is rejected — that would mean the
   *       original was handed back by the idempotency lookup and counted as a replacement, which
   *       would retire the original before repairing that range.
   *   <li>Any replacement that is itself coalesced (more than one token range) is rejected — the
   *       recovery path always produces single-range segments, so a multi-range one is a sign of an
   *       unexpected state that would corrupt coverage accounting.
   * </ul>
   *
   * @param originalSegment the original segment
   * @param replacementSegments the replacement segments
   * @return true if coverage is complete for every original token range, false otherwise
   */
  private boolean verifyCompleteCoverage(
      RepairSegment originalSegment, List<RepairSegment> replacementSegments) {

    if (replacementSegments.isEmpty()) {
      LOG.warn("No replacement segments to verify coverage");
      return false;
    }

    for (RepairSegment rep : replacementSegments) {
      if (rep.getId() != null && rep.getId().equals(originalSegment.getId())) {
        LOG.error(
            "Replacement list contains the original segment {} itself — refusing coverage",
            originalSegment.getId());
        return false;
      }
      if (rep.getTokenRange().getTokenRanges().size() > 1) {
        LOG.error(
            "Replacement segment {} is coalesced ({} ranges) — expected exactly 1",
            rep.getId(),
            rep.getTokenRange().getTokenRanges().size());
        return false;
      }
    }

    List<RingRange> originalRanges = originalSegment.getTokenRange().getTokenRanges();

    for (RingRange originalRange : originalRanges) {
      // Match replacement segments by checking that their start token lies on or after the
      // original range's start in ring-traversal order. We cannot use RingRange.encloses() here
      // because it misclassifies wrapping sub-ranges (e.g. [9B, MIN)) produced when a wrapping
      // original is split at Long.MIN_VALUE: the sub-range has start > end numerically, so
      // encloses() treats it as wrapping and applies the wrong containment logic.
      // Using isTokenInRange (which handles the wrap-around boundary correctly) on the sub-range's
      // start token, plus a direct equality check for the boundary case, is sufficient because
      // every replacement was produced by splitting exactly one original range — there is no risk
      // of a replacement spanning two different original ranges.
      List<RepairSegment> matchingReplacements =
          replacementSegments.stream()
              .filter(
                  seg ->
                      seg.getStartToken().equals(originalRange.getStart())
                          || isTokenInRange(
                              seg.getStartToken(),
                              originalRange.getStart(),
                              originalRange.getEnd()))
              .collect(Collectors.toList());

      if (!verifyRangeCoverage(originalRange, matchingReplacements)) {
        LOG.warn(
            "Replacement segments do not fully cover original token range [{}, {})",
            originalRange.getStart(),
            originalRange.getEnd());
        return false;
      }
    }

    LOG.info(
        "Verified complete coverage with {} replacement segments across {} original token range(s)",
        replacementSegments.size(),
        originalRanges.size());
    return true;
  }

  /**
   * Verifies that the given replacement segments fully and contiguously cover a single original
   * token range, with no gaps.
   *
   * @param originalRange the original token range to verify coverage for
   * @param replacementSegments the replacement segments assigned to this original range
   * @return true if coverage is complete for this range, false otherwise
   */
  private boolean verifyRangeCoverage(
      RingRange originalRange, List<RepairSegment> replacementSegments) {

    if (replacementSegments.isEmpty()) {
      LOG.warn(
          "No replacement segments cover original token range [{}, {})",
          originalRange.getStart(),
          originalRange.getEnd());
      return false;
    }

    BigInteger originalStart = originalRange.getStart();
    BigInteger originalEnd = originalRange.getEnd();

    LOG.debug("Verifying coverage for original range [{}, {})", originalStart, originalEnd);

    // Sort replacement segments by ring distance from original start
    // This handles both normal and wrap-around ranges correctly
    List<RepairSegment> sorted = new ArrayList<>(replacementSegments);
    sorted.sort(
        Comparator.comparing(seg -> ringDistanceFromStart(seg.getStartToken(), originalStart)));

    // Check that first replacement starts at original start
    if (!sorted.get(0).getStartToken().equals(originalStart)) {
      LOG.warn(
          "First replacement segment does not start at original start token. Expected: {}, Got: {}",
          originalStart,
          sorted.get(0).getStartToken());
      return false;
    }

    // Check that last replacement ends at original end
    if (!sorted.get(sorted.size() - 1).getEndToken().equals(originalEnd)) {
      LOG.warn(
          "Last replacement segment does not end at original end token. Expected: {}, Got: {}",
          originalEnd,
          sorted.get(sorted.size() - 1).getEndToken());
      return false;
    }

    // Check for gaps between replacement segments
    for (int i = 0; i < sorted.size() - 1; i++) {
      BigInteger currentEnd = sorted.get(i).getEndToken();
      BigInteger nextStart = sorted.get(i + 1).getStartToken();

      if (!currentEnd.equals(nextStart)) {
        LOG.warn("Gap detected between replacement segments: {} to {}", currentEnd, nextStart);
        return false;
      }
    }

    LOG.info(
        "Verified complete coverage for range [{}, {}) with {} replacement segments",
        originalStart,
        originalEnd,
        sorted.size());
    return true;
  }

  /**
   * Recomputes the repair run's total segment count from the segment DAO and persists it. This is
   * called after a successful topology-change recovery so that the stored {@code segment_count}
   * stays in sync with the actual number of segments (original + replacements - retired original,
   * but the retired original is DONE so it still counts toward the total). The recomputation is
   * idempotent: calling it multiple times (e.g., concurrent Reaper instances) is safe.
   */
  private void updateRunSegmentCount() {
    int actualCount =
        context.storage.getRepairSegmentDao().getSegmentAmountForRepairRun(repairRunId);
    Optional<RepairRun> runOpt = repairRunDao.getRepairRun(repairRunId);
    if (!runOpt.isPresent()) {
      LOG.warn("Cannot update segment count: repair run {} not found", repairRunId);
      return;
    }
    RepairRun run = runOpt.get();
    if (run.getSegmentCount() == actualCount) {
      LOG.debug(
          "Repair run {} segment count already correct ({}), no update needed",
          repairRunId,
          actualCount);
      return;
    }
    LOG.info(
        "Updating repair run {} segment count from {} to {} after topology change recovery",
        repairRunId,
        run.getSegmentCount(),
        actualCount);
    repairRunDao.updateRepairRun(
        run.with().segmentCount(actualCount).build(repairRunId), Optional.of(false));
  }

  /**
   * Retires the original segment by conditionally updating its state to DONE.
   *
   * @param originalSegment the segment to retire
   * @return true if retirement succeeded, false otherwise
   */
  private boolean retireOriginalSegment(RepairSegment originalSegment) {
    LOG.info("Retiring original segment #{}", originalSegment.getId());

    try {
      // Use conditional update to safely retire the segment
      // Only retire if it's still in NOT_STARTED state
      boolean retired =
          context
              .storage
              .getRepairSegmentDao()
              .updateRepairSegmentStateConditional(
                  originalSegment.getRunId(),
                  originalSegment.getId(),
                  RepairSegment.State.DONE,
                  RepairSegment.State.NOT_STARTED);

      if (retired) {
        LOG.info("Successfully retired original segment #{}", originalSegment.getId());
      } else {
        LOG.warn(
            "Failed to retire original segment #{} - state may have changed",
            originalSegment.getId());
      }

      return retired;
    } catch (RuntimeException e) {
      LOG.error("Runtime error retiring original segment #{}", originalSegment.getId(), e);
      return false;
    }
  }

  private List<String> filterPotentialCoordinatorsByDatacenters(
      Collection<String> datacenters, List<String> potentialCoordinators) throws ReaperException {

    List<Pair<String, String>> coordinatorsWithDc = Lists.newArrayList();
    for (String coordinator : potentialCoordinators) {
      coordinatorsWithDc.add(getNodeDatacenterPair(coordinator));
    }

    List<String> coordinators =
        coordinatorsWithDc.stream()
            .filter(node -> datacenters.contains(node.getRight()) || datacenters.isEmpty())
            .map(nodeTuple -> nodeTuple.getLeft())
            .collect(Collectors.toList());

    LOG.debug(
        "[filterPotentialCoordinatorsByDatacenters] coordinators filtered by dc {}. Before : {} / After : {}",
        datacenters,
        potentialCoordinators,
        coordinators);

    return coordinators;
  }

  private Pair<String, String> getNodeDatacenterPair(String node) throws ReaperException {
    Pair<String, String> result = Pair.of(node, clusterFacade.getDatacenter(cluster, node));
    LOG.debug("[getNodeDatacenterPair] node/datacenter association {}", result);
    return result;
  }

  private void handleResult(UUID segmentId) {
    Optional<RepairSegment> segment =
        context.storage.getRepairSegmentDao().getRepairSegment(repairRunId, segmentId);

    // Don't do rescheduling here, not to spawn uncontrolled amount of threads
    if (segment.isPresent()) {
      RepairSegment.State state = segment.get().getState();
      LOG.debug(
          "In repair run #{}, triggerRepair on segment {} ended with state {}",
          repairRunId,
          segmentId,
          state);
      switch (state) {
        case NOT_STARTED:
          // Unsuccessful repair
          break;

        case DONE:
          // Successful repair
          break;

        default:
          // Another thread has started a new repair on this segment already
          // Or maybe the same repair segment id should never be re-run in which case this is an
          // error
          String msg =
              "handleResult called with a segment state ("
                  + state
                  + ") that it "
                  + "should not have after segmentRunner has tried a repair";
          LOG.error(msg);
          throw new AssertionError(msg);
      }
    } else {
      LOG.warn(
          "In repair run #{}, triggerRepair on segment {} ended, but run is missing",
          repairRunId,
          segmentId);
    }
  }

  void updateLastEvent(String newEvent) {
    synchronized (this) {
      Optional<RepairRun> repairRun = repairRunDao.getRepairRun(repairRunId);
      // absent if deleted. should only happen in tests on backends that delete repair segments.
      if (!repairRun.isPresent() || repairRun.get().getRunState().isTerminated()) {
        LOG.warn(
            "Will not update lastEvent of run that has already terminated. The message was: "
                + "\"{}\"",
            newEvent);
      } else {
        repairRunDao.updateRepairRun(
            repairRun.get().with().lastEvent(newEvent).build(repairRunId), Optional.of(false));
        LOG.info(newEvent);
      }
    }
  }

  void killAndCleanupRunner() {
    context.repairManager.removeRunner(this);
    Thread.currentThread().interrupt();
  }

  /**
   * Updates schedule metrics if this repair run was triggered by a schedule. Extracts the schedule
   * ID from the repair run's cause field and updates the metrics.
   *
   * @param repairRun The completed repair run
   * @param repairRunCompleted The completion time of the repair run
   */
  private void updateScheduleMetricsIfScheduled(RepairRun repairRun, DateTime repairRunCompleted) {
    String cause = repairRun.getCause();
    if (cause != null && cause.startsWith("scheduled run (schedule id ")) {
      try {
        // Extract schedule ID from cause string: "scheduled run (schedule id <UUID>)"
        int startIdx = cause.indexOf("schedule id ") + "schedule id ".length();
        int endIdx = cause.indexOf(')', startIdx);
        if (startIdx > 0 && endIdx > startIdx) {
          String scheduleIdStr = cause.substring(startIdx, endIdx);
          UUID scheduleId = UUID.fromString(scheduleIdStr);

          RepairScheduleService scheduleService =
              RepairScheduleService.create(context, repairRunDao);
          scheduleService.updateScheduleMetricsAfterRepair(scheduleId, repairRunCompleted);

          LOG.debug(
              "Updated schedule metrics for schedule {} after repair run {} completed",
              scheduleId,
              repairRun.getId());
        }
      } catch (Exception e) {
        LOG.warn(
            "Failed to update schedule metrics for repair run {}: {}",
            repairRun.getId(),
            e.getMessage());
      }
    }
  }

  private String metricName(
      String metric, String clusterName, String keyspaceName, UUID repairRunId) {
    return MetricRegistry.name(
        RepairRunner.class,
        metric,
        cleanName(clusterName),
        cleanName(keyspaceName),
        cleanId(repairRunId));
  }

  private String metricName(String metric, String clusterName, UUID repairRunId) {
    return MetricRegistry.name(
        RepairRunner.class, metric, cleanName(clusterName), cleanId(repairRunId));
  }

  private RepairRun fixMissingRepairRunTables(RepairRun repairRun, RepairUnit repairUnit)
      throws ReaperException {
    if (repairRun.getTables().isEmpty()) {
      RepairRun newRepairRun =
          repairRun
              .with()
              .tables(RepairUnitService.create(context).getTablesToRepair(cluster, repairUnit))
              .build(repairRun.getId());

      repairRunDao.updateRepairRun(newRepairRun, Optional.of(false));
      return newRepairRun;
    }
    return repairRun;
  }

  public Cluster getCluster() {
    return this.cluster;
  }
}
