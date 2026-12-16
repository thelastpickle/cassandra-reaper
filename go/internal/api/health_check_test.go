package api

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

var healthTestStart = time.Date(2026, 12, 16, 10, 20, 48, 644_000_000, time.UTC)

func newTestStorage(t *testing.T) *storage.Storage {
	t.Helper()
	s, err := storage.NewStorage("", storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// countingClusters counts GetClusters calls and fails them while err is set.
type countingClusters struct {
	storage.ClusterDAO
	calls *atomic.Int32
	err   *atomic.Pointer[error]
}

func (c countingClusters) GetClusters(ctx context.Context) ([]core.Cluster, error) {
	c.calls.Add(1)
	if e := c.err.Load(); e != nil {
		return nil, *e
	}
	return c.ClusterDAO.GetClusters(ctx)
}

// withCountingClusters installs countingClusters on s and returns its counter and error switch.
func withCountingClusters(s *storage.Storage) (*atomic.Int32, *atomic.Pointer[error]) {
	calls, fail := new(atomic.Int32), new(atomic.Pointer[error])
	storage.WithFaults(s, storage.Faults{
		ClusterDao: func(real storage.ClusterDAO) storage.ClusterDAO {
			return countingClusters{ClusterDAO: real, calls: calls, err: fail}
		},
	})
	return calls, fail
}

func TestReaperHealthCheck_healthy(t *testing.T) {
	clock := testutil.NewFakeClock(healthTestStart)
	h := NewHealthCheck(newTestStorage(t), clock)
	r := h.Execute(context.Background())
	if !r.Healthy || r.Message != "" || r.Err != nil {
		t.Errorf("result = %+v, want healthy", r)
	}
	if !r.Timestamp.Equal(healthTestStart) {
		t.Errorf("Timestamp = %v, want %v", r.Timestamp, healthTestStart)
	}
}

func TestReaperHealthCheck_cachedWithinInterval(t *testing.T) {
	clock := testutil.NewFakeClock(healthTestStart)
	s := newTestStorage(t)
	calls, _ := withCountingClusters(s)
	h := NewHealthCheck(s, clock)

	h.Execute(context.Background())
	h.Execute(context.Background())
	clock.Advance(healthCheckInterval)
	r := h.Execute(context.Background())
	if n := calls.Load(); n != 1 {
		t.Errorf("GetClusters calls up to +5s = %d, want 1", n)
	}
	if !r.Timestamp.Equal(healthTestStart) {
		t.Errorf("cached Timestamp = %v, want the first one %v", r.Timestamp, healthTestStart)
	}
	clock.Advance(time.Millisecond)
	r = h.Execute(context.Background())
	if n := calls.Load(); n != 2 {
		t.Errorf("GetClusters calls after +5s = %d, want 2", n)
	}
	if !r.Timestamp.Equal(clock.Now()) {
		t.Errorf("fresh Timestamp = %v, want %v", r.Timestamp, clock.Now())
	}
}

func TestReaperHealthCheck_daoError(t *testing.T) {
	clock := testutil.NewFakeClock(healthTestStart)
	s := newTestStorage(t)
	_, fail := withCountingClusters(s)
	boom := fmt.Errorf("wrap: %w", errors.New("boom"))
	fail.Store(&boom)
	h := NewHealthCheck(s, clock)

	r := h.Execute(context.Background())
	if r.Healthy || r.Message != "wrap: boom" || !errors.Is(r.Err, boom) {
		t.Fatalf("result = %+v, want unhealthy with the DAO error", r)
	}

	fail.Store(nil)
	clock.Advance(healthCheckInterval)
	if r := h.Execute(context.Background()); r.Healthy {
		t.Error("healthy at +5s exactly, want the cached unhealthy result")
	}
	clock.Advance(time.Millisecond)
	if r := h.Execute(context.Background()); !r.Healthy {
		t.Errorf("result after the interval = %+v, want healthy", r)
	}
}

func TestReaperHealthCheck_scheduleDaoError(t *testing.T) {
	s := newTestStorage(t)
	storage.WithFaults(s, storage.Faults{
		RepairScheduleDao: func(real storage.RepairScheduleDAO) storage.RepairScheduleDAO {
			return failingSchedules{real}
		},
	})
	r := NewHealthCheck(s, testutil.NewFakeClock(healthTestStart)).Execute(context.Background())
	if r.Healthy || r.Message != "schedules down" {
		t.Errorf("result = %+v, want unhealthy", r)
	}
}

type failingSchedules struct{ storage.RepairScheduleDAO }

func (failingSchedules) GetAllRepairSchedules(context.Context) ([]core.RepairSchedule, error) {
	return nil, errors.New("schedules down")
}

func TestReaperHealthCheck_storageClosed(t *testing.T) {
	clock := testutil.NewFakeClock(healthTestStart)
	s := newTestStorage(t)
	h := NewHealthCheck(s, clock)
	if r := h.Execute(context.Background()); !r.Healthy {
		t.Fatalf("result before close = %+v", r)
	}
	_ = s.Close()
	clock.Advance(time.Second)
	r := h.Execute(context.Background())
	if r.Healthy || r.Message != "storage not connected" || r.Err != nil {
		t.Errorf("result = %+v, want unhealthy: storage not connected", r)
	}
	if !r.Timestamp.Equal(clock.Now()) {
		t.Errorf("Timestamp = %v, want now (not cached)", r.Timestamp)
	}
}

// stepClock advances by step on every Now, so Execute measures a non-zero duration.
type stepClock struct {
	now  time.Time
	step time.Duration
}

func (c *stepClock) Now() time.Time { c.now = c.now.Add(c.step); return c.now }

func TestReaperHealthCheck_durationGoExtra(t *testing.T) {
	c := &stepClock{now: healthTestStart, step: 3 * time.Millisecond}
	r := NewHealthCheck(newTestStorage(t), c).Execute(context.Background())
	if r.Duration <= 0 {
		t.Errorf("Duration = %v, want > 0", r.Duration)
	}
}
