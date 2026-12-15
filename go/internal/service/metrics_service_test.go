package service

import (
	"math"
	"testing"
)

// Java: MetricsServiceTest is not ported: it covers tpstats, dropped messages and latencies
// only, all dropped (see metrics_service.go).

// javaIntFromDouble is Java's (int) cast of a double.
func TestMetricsService_javaIntFromDoubleGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	for _, tc := range []struct {
		in   float64
		want int32
	}{
		{40.7, 40}, {-40.7, -40}, {0, 0}, {100, 100},
		{math.NaN(), 0},
		{math.Inf(1), math.MaxInt32}, {1e12, math.MaxInt32},
		{math.Inf(-1), math.MinInt32}, {-1e12, math.MinInt32},
	} {
		if got := javaIntFromDouble(tc.in); got != tc.want {
			t.Errorf("javaIntFromDouble(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
