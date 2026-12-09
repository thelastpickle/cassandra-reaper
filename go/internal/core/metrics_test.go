package core

import "testing"

func TestGenericMetric_MetricFullID(t *testing.T) {
	m := GenericMetric{
		MetricDomain: "org.apache.cassandra.metrics",
		MetricType:   "ThreadPools",
		MetricScope:  "RepairJobs",
		MetricName:   "PendingTasks",
	}
	want := "org.apache.cassandra.metrics:type=ThreadPools,scope=RepairJobs,name=PendingTasks"
	if got := m.MetricFullID(); got != want {
		t.Errorf("MetricFullID() = %q, want %q", got, want)
	}

	m.MetricScope = ""
	want = "org.apache.cassandra.metrics:type=ThreadPools,scope= ,name=PendingTasks"
	if got := m.MetricFullID(); got != want {
		t.Errorf("MetricFullID() with empty scope = %q, want %q", got, want)
	}
}
