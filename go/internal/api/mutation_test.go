package api

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// Boundary cases for mutants that survived the ported tests.

func TestParseScheduleTriggerTime_boundaries(t *testing.T) {
	cases := []struct {
		in   string
		want time.Time
	}{
		{"2026-01-02T23:59:59", time.Date(2026, 1, 2, 23, 59, 59, 0, time.UTC)},
		{"2026-01-02T10:59", time.Date(2026, 1, 2, 10, 59, 0, 0, time.UTC)},
		{"2026-01-02T10.5000000000000", time.Date(2026, 1, 2, 10, 30, 0, 0, time.UTC)},
		{"2026-01-02T10:00:00+23:00", time.Date(2026, 1, 2, 10, 0, 0, 0, time.FixedZone("", 23*3600))},
		{"2026-01-02T10:00:00+05:59", time.Date(2026, 1, 2, 10, 0, 0, 0, time.FixedZone("", 5*3600+59*60))},
		{"2026-01-02T10:00:00+05:30:59", time.Date(2026, 1, 2, 10, 0, 0, 0, time.FixedZone("", 5*3600+30*60+59))},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			got, err := parseScheduleTriggerTime(tc.in, time.UTC)
			if err != nil {
				t.Fatalf("error: %v", err)
			}
			if !got.Equal(tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
	if _, err := parseScheduleTriggerTime("2026-01-02T10:00:00+05:30:60", time.UTC); !errors.Is(err, errTriggerTime) {
		t.Errorf("seconds 60: err = %v, want errTriggerTime", err)
	}
}

func TestJacksonInteger_fractionalLimits(t *testing.T) {
	for lit, want := range map[string]int{"2147483647.0": 2147483647, "-2147483648.0": -2147483648} {
		got, err := jacksonInteger(json.RawMessage(lit))
		if err != nil || got == nil || *got != want {
			t.Errorf("%s: got %v, %v; want %d", lit, got, err, want)
		}
	}
	for _, lit := range []string{"2147483648.0", "-2147483649.0"} {
		if _, err := jacksonInteger(json.RawMessage(lit)); !errors.Is(err, errUnprocessableJSON) {
			t.Errorf("%s: err = %v, want errUnprocessableJSON", lit, err)
		}
	}
}

// A non-incremental schedule may carry threshold 0: only a threshold above 0 needs incremental
// repair (Java: percentUnrepairedThreshold > 0 && !incremental).
func TestRepairScheduleResource_addRepairScheduleZeroThreshold(t *testing.T) {
	e := newScheduleEnv(t)
	got := e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7&percentUnrepairedThreshold=0")
	if got.StatusCode != 201 {
		t.Fatalf("status = %d %s, want 201", got.StatusCode, got.Body)
	}
	if s := e.scheduleFrom(t, got); s.PercentUnrepairedThreshold != 0 {
		t.Errorf("PercentUnrepairedThreshold = %d, want 0", s.PercentUnrepairedThreshold)
	}
}
