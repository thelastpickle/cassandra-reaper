package storage

// Java member                  | Go member        | Notes
// System.currentTimeMillis()   | Clock.Now()      | Read as Now().UnixMilli(), so expiry compares int64 millis as Java does.

import "time"

// Clock tells the current time. testutil.FakeClock satisfies it in tests.
type Clock interface {
	Now() time.Time
}

// realClock is the wall clock.
type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
