package service

import (
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

var _ ClusterFacade = (*enginetest.FakeClusterFacade)(nil)

func TestNewAppContext(t *testing.T) {
	a := NewAppContext()
	if !a.IsRunning.Load() {
		t.Error("IsRunning = false, want true")
	}
	if a.ReaperInstanceID.IsZero() || a.ReaperInstanceID[6]>>4 != 1 {
		t.Errorf("ReaperInstanceID = %v, want a version-1 (time-based) UUID", a.ReaperInstanceID)
	}
	if b := NewAppContext(); b.ReaperInstanceID == a.ReaperInstanceID {
		t.Error("two contexts share an instance id")
	}
	if a.Metrics == nil {
		t.Error("Metrics is nil, want a registry (Java: new MetricRegistry())")
	}
	if a.Clock == nil {
		t.Fatal("Clock is nil, want the wall clock")
	}
	if d := time.Since(a.Clock.Now()); d < 0 || d > time.Minute {
		t.Errorf("Clock.Now() is %v away from the wall clock", d)
	}
}
