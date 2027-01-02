package api

// Java member                     | Go member              | Notes
// --------------------------------|------------------------|---------------------------------------------
// ReaperHealthCheck.HEALTH_CHECK_INTERVAL | healthCheckInterval | The ReaperHealthCheck.interval.seconds system property is not read; the image never sets it.
// ReaperHealthCheck.nextCheck     | HealthCheck.nextCheck  | Guarded by mu instead of volatile.
// ReaperHealthCheck.lastResult    | HealthCheck.lastResult | Same.
// ReaperHealthCheck.check         | HealthCheck.check      |
// HealthCheck.execute (metrics)   | HealthCheck.Execute    | Times check; returns a copy instead of mutating the cached Result.
// HealthCheck.Result              | HealthResult           | Err holds the Throwable.

import (
	"context"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// healthCheckInterval is how long a storage check result is reused.
//
// Java: ReaperHealthCheck.HEALTH_CHECK_INTERVAL (ReaperHealthCheck.interval.seconds, default 5)
const healthCheckInterval = 5 * time.Second

// Clock is the time source; testutil.FakeClock satisfies it.
type Clock interface{ Now() time.Time }

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// HealthStorage is what the health check reads; every storage.Store satisfies it.
type HealthStorage interface {
	IsStorageConnected() bool
	ClusterDao() storage.ClusterDAO
	RepairScheduleDao() storage.RepairScheduleDAO
}

var _ HealthStorage = storage.Store(nil)

// HealthResult is a health check result.
//
// Java: com.codahale.metrics.health.HealthCheck.Result
type HealthResult struct {
	Healthy   bool
	Message   string
	Err       error
	Duration  time.Duration // set by Execute
	Timestamp time.Time     // when the result was created
}

// HealthCheck reports whether storage answers, checking it at most once per
// healthCheckInterval.
//
// Java: ReaperHealthCheck
type HealthCheck struct {
	storage HealthStorage
	clock   Clock

	mu         sync.Mutex // held across the DAO calls: one check at a time
	nextCheck  time.Time
	lastResult HealthResult
}

// NewHealthCheck returns a health check of st; a nil clock is the wall clock.
func NewHealthCheck(st HealthStorage, clock Clock) *HealthCheck {
	if clock == nil {
		clock = wallClock{}
	}
	return &HealthCheck{storage: st, clock: clock}
}

// Execute runs the check and returns its result with Duration set.
//
// Java: HealthCheck.execute
func (h *HealthCheck) Execute(ctx context.Context) HealthResult {
	start := h.clock.Now()
	r := h.check(ctx)
	r.Duration = h.clock.Now().Sub(start)
	return r
}

// Java: ReaperHealthCheck.check
func (h *HealthCheck) check(ctx context.Context) HealthResult {
	if h.storage.IsStorageConnected() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if now := h.clock.Now(); now.After(h.nextCheck) {
			h.nextCheck = now.Add(healthCheckInterval)
			h.lastResult = h.checkStorage(ctx)
		}
		return h.lastResult
	}
	return HealthResult{Healthy: false, Message: "storage not connected", Timestamp: h.clock.Now()}
}

// checkStorage is the try block of ReaperHealthCheck.check.
func (h *HealthCheck) checkStorage(ctx context.Context) HealthResult {
	if _, err := h.storage.ClusterDao().GetClusters(ctx); err != nil {
		return h.unhealthy(err)
	}
	if _, err := h.storage.RepairScheduleDao().GetAllRepairSchedules(ctx); err != nil {
		return h.unhealthy(err)
	}
	return HealthResult{Healthy: true, Timestamp: h.clock.Now()}
}

// unhealthy is Result.unhealthy(Throwable): the message is the error's.
func (h *HealthCheck) unhealthy(err error) HealthResult {
	return HealthResult{Healthy: false, Message: err.Error(), Err: err, Timestamp: h.clock.Now()}
}
