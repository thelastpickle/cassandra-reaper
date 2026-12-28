package httpproxy

// Repair triggering, the job poller and notifications of HttpCassandraManagementProxy.
//
// Deviations from Java:
//   - Where Java lets an unchecked exception escape TriggerRepair (an empty PUT response is a
//     NullPointerException; a repair id that is not "repair-<int>" is a
//     StringIndexOutOfBoundsException or NumberFormatException; a RingRange with a null bound is
//     a NullPointerException), Go returns an error and registers nothing.
//   - New does not start the poller: the connection factory calls StartJobPoller, and cancelling
//     its ctx stops it. Java schedules the poller in the constructor and never stops it.
//   - A status change without a status is skipped as an unknown ProgressEventType. Java's
//     valueOf(null) throws NullPointerException, which aborts the job's pass before its count
//     advances, so the job would be retried, and fail, on every poll.
//   - A pass stops early once ctx is cancelled instead of logging a failure for every job.

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/mgmtapi"
)

// DefaultPollInterval is how often the job poller asks for each tracked job's status.
//
// Java: HttpCassandraManagementProxy.DEFAULT_POLL_INTERVAL_IN_MILLISECONDS
const DefaultPollInterval = 5000 * time.Millisecond

// jobStatusTracker counts the status changes of a job already dispatched.
//
// Java: JobStatusTracker
type jobStatusTracker struct {
	latestNotificationCount atomic.Int32
}

// Java: HttpCassandraManagementProxy.triggerRepair
func (p *Proxy) TriggerRepair(ctx context.Context, keyspace string, repairParallelism core.RepairParallelism,
	columnFamilies []string, repairType core.RepairType, datacenters []string,
	repairStatusHandler management.RepairStatusHandler, associatedTokens []core.RingRange, repairThreadCount int) (int, error) {
	// Gson writes an empty list as [] and omits null; the generated client drops nil slices and
	// keeps empty non-nil ones, so ranges and tables are never nil. datacenters is not sent.
	ranges := []mgmtapi.RingRange{}
	if repairType.IsSubrange() {
		ranges = make([]mgmtapi.RingRange, 0, len(associatedTokens))
		for _, i := range associatedTokens {
			if i.Start == nil || i.End == nil {
				return 0, errors.New("Failed to trigger repair: token range with a missing bound") //lint:ignore ST1005 Java's exception prefix
			}
			ranges = append(ranges, mgmtapi.RingRange{Start: javaLongValue(i.Start), End: javaLongValue(i.End)})
		}
	}
	tables := append(make([]string, 0, len(columnFamilies)), columnFamilies...)

	req := mgmtapi.NewRepairRequest(keyspace)
	req.SetFullRepair(repairType.IsFull())
	req.SetTables(tables)
	req.SetRepairParallelism(repairParallelism.Name())
	req.SetRepairThreadCount(int32(repairThreadCount)) //nolint:gosec // G115: within int32, the API parses the count with ParseInt(raw, 10, 32) and auto-scheduling uses 1
	req.SetAssociatedTokens(ranges)
	resp, _, err := p.api().PutRepairV2(ctx).RepairRequest(*req).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	if err != nil {
		return 0, fmt.Errorf("Failed to trigger repair: %w", err) //lint:ignore ST1005 Java's ReaperException wraps the ApiException
	}
	if resp == nil {
		return 0, errors.New("Failed to trigger repair: empty response") //lint:ignore ST1005 Java's exception prefix
	}
	jobID := resp.GetRepairId()

	repairNo, err := parseRepairNumber(jobID)
	if err != nil {
		return 0, fmt.Errorf("Failed to trigger repair: %w", err) //lint:ignore ST1005 Java's exception prefix
	}

	// Deviation (decision 2026-12-17): repair number 0 means Cassandra had nothing to repair and
	// ran no session; the caller marks the segment DONE without waiting for notifications. Java
	// registers it anyway and never removes it, so every later "repair-0" re-delivers the job's
	// COMPLETE to the first segment's stale handler ("illegal multiple 'COMPLETE'" each poll).
	if repairNo == 0 {
		return 0, nil
	}

	p.mu.Lock()
	if _, ok := p.repairStatusExecutors[repairNo]; !ok {
		p.repairStatusExecutors[repairNo] = newSerialExecutor()
	}
	if _, ok := p.repairStatusHandlers[repairNo]; !ok {
		p.repairStatusHandlers[repairNo] = repairStatusHandler
	}
	p.jobTracker[jobID] = &jobStatusTracker{}
	p.mu.Unlock()
	return repairNo, nil
}

// parseRepairNumber is Integer.parseInt(jobId.substring(7)): like Java, it does not check the
// "repair-" prefix.
func parseRepairNumber(jobID string) (int, error) {
	if len(jobID) < 7 {
		return 0, fmt.Errorf("malformed repair id %q", jobID)
	}
	n, err := strconv.ParseInt(jobID[7:], 10, 32)
	if err != nil {
		return 0, fmt.Errorf("malformed repair id %q: %w", jobID, err)
	}
	return int(n), nil
}

// javaLongValue is BigInteger.longValue(): the low 64 bits in two's complement.
func javaLongValue(x *big.Int) int64 {
	var mask = new(big.Int).SetUint64(^uint64(0))
	return int64(new(big.Int).And(x, mask).Uint64()) //nolint:gosec // G115: BigInteger.longValue() keeps the low 64 bits as two's complement
}

// Java: HttpCassandraManagementProxy.removeRepairStatusHandler
func (p *Proxy) RemoveRepairStatusHandler(repairNo int) {
	jobID := fmt.Sprintf("repair-%d", repairNo)
	// Remove the job from jobTracker first so new poller iterations do not pick it up.
	// Entries already captured by an in-flight entrySet() iteration are handled safely
	// by the null checks in dispatchNotification().
	p.mu.Lock()
	delete(p.jobTracker, jobID)
	p.mu.Unlock()

	p.mu.Lock()
	delete(p.repairStatusHandlers, repairNo)
	p.mu.Unlock()

	p.mu.Lock()
	repairStatusExecutor := p.repairStatusExecutors[repairNo]
	delete(p.repairStatusExecutors, repairNo)
	p.mu.Unlock()
	if repairStatusExecutor != nil {
		repairStatusExecutor.shutdown()
	}
}

// Java: HttpCassandraManagementProxy.getJobStatus
func (p *Proxy) getJobStatus(ctx context.Context, id string) (*mgmtapi.Job, error) {
	// Poll with HTTP client the job's status
	job, _, err := p.api().GetJobStatus(ctx).JobId(id).Execute() //nolint:bodyclose // Execute has already read and closed the body (mgmtapi/api_default.go)
	return job, err
}

// StartJobPoller runs notificationsTracker with a fixed delay in its own goroutine: first after
// 2*pollInterval, then pollInterval after each pass ends, until ctx is done. sem, if non-nil, is
// acquired around each pass: Java's JobStatusPoller pool (2 threads) shared by all proxies.
//
// Java: HttpCassandraManagementProxy.scheduleJobPoller
func (p *Proxy) StartJobPoller(ctx context.Context, pollInterval time.Duration, sem chan struct{}) {
	go func() {
		timer := time.NewTimer(2 * pollInterval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			if sem != nil {
				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					return
				}
			}
			p.notificationsTracker(ctx)
			if sem != nil {
				<-sem
			}
			timer.Reset(pollInterval)
		}
	}()
}

type trackedJob struct {
	jobID   string
	tracker *jobStatusTracker
}

// notificationsTracker is one poll pass over every tracked job. A failure on one job is logged and
// the pass goes on with the others; the job is retried on the next pass.
//
// Java: HttpCassandraManagementProxy.notificationsTracker
func (p *Proxy) notificationsTracker(ctx context.Context) {
	p.mu.Lock()
	entries := make([]trackedJob, 0, len(p.jobTracker))
	for jobID, tracker := range p.jobTracker {
		entries = append(entries, trackedJob{jobID, tracker})
	}
	p.mu.Unlock()

	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		if err := p.processJobEntrySafely(ctx, entry); err != nil {
			logging.For(httpCassandraManagementProxyLogger).Warn("Failed to process jobTracker entry in notificationsTracker, will retry on next poll",
				"key", entry.jobID, "error", err)
		}
	}
}

// processJobEntrySafely turns a panic in processJobEntry into an error, as Java's catch of
// RuntimeException does.
func (p *Proxy) processJobEntrySafely(ctx context.Context, entry trackedJob) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return p.processJobEntry(ctx, entry)
}

// Java: HttpCassandraManagementProxy.processJobEntry
func (p *Proxy) processJobEntry(ctx context.Context, entry trackedJob) error {
	jobID := entry.jobID
	job, err := p.getJobStatus(ctx, jobID)
	if err != nil {
		return err
	}
	if job == nil {
		// Java's job.getStatusChanges() throws NullPointerException.
		return errors.New("empty job status response")
	}
	if job.StatusChanges == nil {
		logging.For(httpCassandraManagementProxyLogger).Warn("Job returned null statusChanges in notificationsTracker, skipping", "jobId", jobID)
		return nil
	}
	availableNotifications := len(job.StatusChanges)
	currentNotificationCount := int(entry.tracker.latestNotificationCount.Load())
	if currentNotificationCount >= availableNotifications {
		return nil
	}
	rawID := job.Id
	if rawID == nil || !strings.HasPrefix(*rawID, "repair-") || len(*rawID) <= 7 {
		id := "null"
		if rawID != nil {
			id = *rawID
		}
		logging.For(httpCassandraManagementProxyLogger).Warn("Job has malformed id in notificationsTracker, skipping", "jobId", jobID, "id", id)
		return nil
	}
	// remove "repair-" prefix once per job, not per notification
	n, err := strconv.ParseInt((*rawID)[7:], 10, 32)
	if err != nil {
		return err
	}
	repairNo := int(n)
	for i := currentNotificationCount; i < availableNotifications; i++ {
		p.dispatchNotification(repairNo, jobID, i, job.StatusChanges[i])
		entry.tracker.latestNotificationCount.Add(1)
	}
	return nil
}

// Java: HttpCassandraManagementProxy.dispatchNotification
func (p *Proxy) dispatchNotification(repairNo int, jobID string, index int, statusChange mgmtapi.StatusChange) {
	progressType, err := management.ParseProgressEventType(statusChange.GetStatus())
	if err != nil {
		logging.For(httpCassandraManagementProxyLogger).Warn("Unknown ProgressEventType, skipping",
			"status", statusChange.GetStatus(), "repairNo", repairNo, "jobId", jobID, "index", index)
		return
	}

	p.mu.Lock()
	executor := p.repairStatusExecutors[repairNo]
	p.mu.Unlock()
	if executor == nil {
		// The repair was cleaned up concurrently; skip this event safely.
		logging.For(httpCassandraManagementProxyLogger).Warn("Executor for repairNo is null while processing jobId notification index, skipping",
			"repairNo", repairNo, "jobId", jobID, "index", index)
		return
	}

	p.mu.Lock()
	handler := p.repairStatusHandlers[repairNo]
	p.mu.Unlock()
	if handler == nil {
		logging.For(httpCassandraManagementProxyLogger).Warn("Handler for repairNo is null while processing jobId notification index, skipping",
			"repairNo", repairNo, "jobId", jobID, "index", index)
		return
	}

	message := statusChange.GetMessage()
	if err := executor.submit(func() {
		handler.Handle(repairNo, &progressType, message, p)
	}); err != nil {
		// Covers RejectedExecutionException if the executor was shut down
		// concurrently between the null check above and this call.
		logging.For(httpCassandraManagementProxyLogger).Warn("Failed to submit notification",
			"repairNo", repairNo, "jobId", jobID, "index", index, "error", err)
	}
}
