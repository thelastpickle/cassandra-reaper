package service

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// On distributed storage an incremental repair runs under the lead of its run, so that no two of its
// segments run at once; a runner that does not get it leaves its segment alone.
//
// Java: SegmentRunner.takeLead, renewLead, releaseLead
func TestSegmentRunner_incrementalLeadGoExtra(t *testing.T) {
	for _, c := range []struct {
		name         string
		held         bool // another instance has the lead
		err          error
		state        core.SegmentState
		calls        []string // the distinct calls, in the order of their first
		failed, left int      // takeLead.failed, leads left
	}{
		{name: "taken", state: core.SegmentStateDone, calls: []string{"take", "renew", "release"}},
		{name: "another's", held: true, state: core.SegmentStateNotStarted, calls: []string{"take"}, failed: 1, left: 1},
		{name: "storage down", err: errors.New("storage down"), state: core.SegmentStateNotStarted, calls: []string{"take"}, failed: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			resetSegmentRunners(t)
			shortSleeps(t)
			logs := repairRunnerLogs(t)
			f := newSegmentRunnerFixture(t, enginetest.UnitIncremental(true))
			d := distribute(f.ctx, 2)
			if c.held {
				d.leads[f.runID] = false
			}
			d.leadErr = c.err
			var wg sync.WaitGroup
			f.onTrigger(t, &wg, func(h management.RepairStatusHandler) {
				for _, e := range []management.ProgressEventType{management.ProgressEventStart, management.ProgressEventSuccess, management.ProgressEventComplete} {
					h.Handle(1, &e, "", f.proxy)
				}
			})
			sr := f.newRunner(t, 10*time.Second, 1)
			sr.unit = f.unit

			sr.Run(context.Background())
			wg.Wait()

			if s := f.segment(t); s.State != c.state || s.FailCount != 0 {
				t.Errorf("segment = %s, fail count %d; want %s, 0", s.State, s.FailCount, c.state)
			}
			var names []string
			for _, call := range d.leadCalls {
				name, id := call[:len(call)-37], call[len(call)-36:]
				if id != f.runID.String() {
					t.Errorf("%s, want the lead of run %s", call, f.runID)
				}
				if !slices.Contains(names, name) {
					names = append(names, name)
				}
			}
			if !slices.Equal(names, c.calls) {
				t.Errorf("lead calls = %v, want %v", d.leadCalls, c.calls)
			}
			if len(d.leads) != c.left {
				t.Errorf("leads left = %v, want %d", d.leads, c.left)
			}
			if n := testMetrics(t, f.ctx).CounterValue("io.cassandrareaper.service.SegmentRunner.takeLead.failed"); int(n) != c.failed {
				t.Errorf("takeLead.failed = %d, want %d", n, c.failed)
			}
			if n := logs.Count("Failed to take the lead of " + f.runID.String()); (n > 0) != (c.err != nil) {
				t.Errorf("failures logged = %d, error %v", n, c.err)
			}
		})
	}
}

// An incremental repair whose lead passed to another instance does not end DONE.
func TestSegmentRunner_incrementalLeadLostGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t, enginetest.UnitIncremental(true))
	d := distribute(f.ctx, 2)
	var wg sync.WaitGroup
	f.onTrigger(t, &wg, func(h management.RepairStatusHandler) {
		start, success := management.ProgressEventStart, management.ProgressEventSuccess
		h.Handle(1, &start, "", f.proxy)
		d.mu.Lock()
		d.leads[f.runID] = false
		d.mu.Unlock()
		h.Handle(1, &success, "", f.proxy)
	})
	sr := f.newRunner(t, 200*time.Millisecond, 1)
	sr.unit = f.unit

	sr.Run(context.Background())
	wg.Wait()

	f.assertState(t, core.SegmentStateNotStarted, 1)
	if n := testMetrics(t, f.ctx).CounterValue("io.cassandrareaper.service.SegmentRunner.renewLead.failed"); n == 0 {
		t.Error("renewLead.failed = 0")
	}
	if mine, held := d.leads[f.runID]; !held || mine {
		t.Errorf("the other instance's lead: held %v, mine %v", held, mine)
	}
}
