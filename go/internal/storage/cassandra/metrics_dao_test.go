package cassandra

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

// The rows and the answers are Java's (testdata/java-dao: ScheduleRows.java.txt).
func TestMetricsDAO_percentRepairedAsJava(t *testing.T) {
	session := daoSession(t)
	clock := testutil.NewFakeClock(javaCreated.In(time.FixedZone("elsewhere", -5*3600))) // the zone does not count
	at := func(minutes int) {
		clock.Set(javaCreated.Add(time.Duration(minutes) * time.Minute).In(clock.Now().Location()))
	}
	metric := func(node string, percent int) core.PercentRepairedMetric {
		return core.PercentRepairedMetric{Cluster: "c1", RepairScheduleID: javaLastRun, Node: node, KeyspaceName: "ks", TableName: "t", PercentRepaired: percent}
	}
	writer, reader := NewMetricsDAO(session, clock), NewMetricsDAO(session, clock)
	for _, m := range []struct {
		minutes, percent int
		node             string
	}{{0, 20, "n2"}, {0, 10, "n1"}, {7, 11, "n1"}, {26, 12, "n1"}} {
		at(m.minutes)
		writer.StorePercentRepairedMetric(metric(m.node, m.percent))
	}

	rows := func(lines []string) map[string]jsonRow {
		m := map[string]jsonRow{}
		for _, line := range lines {
			row := parseRow(t, line)
			delete(row, "ts") // the real time in Java's rows
			m[row["time_bucket"].(string)+" "+row["node"].(string)] = row
		}
		return m
	}
	if got, java := rows(selectLines(t, session, "percent_repaired_by_schedule")), rows(capturedLines(t, "percent_repaired_by_schedule")); len(java) != 4 || !reflect.DeepEqual(got, java) {
		t.Errorf("rows:\ngot  %v\nJava %v", got, java)
	}
	var ttl int
	var ts time.Time
	if err := session.Query("SELECT ttl(percent_repaired), ts FROM percent_repaired_by_schedule WHERE cluster_name = 'c1' AND repair_schedule_id = "+
		javaLastRun.String()+" AND time_bucket = '202601020330'").Scan(&ttl, &ts); err != nil {
		t.Fatal(err)
	}
	if ttl <= 3500 || ttl > 3600 || !ts.Equal(javaCreated.Add(26*time.Minute)) {
		t.Errorf("ttl %d, ts %v; want an hour from %v", ttl, ts, javaCreated.Add(26*time.Minute))
	}

	first := []core.PercentRepairedMetric{metric("n1", 10), metric("n2", 20)}
	second, third := []core.PercentRepairedMetric{metric("n1", 11)}, []core.PercentRepairedMetric{metric("n1", 12)}
	for _, c := range []struct {
		minutes, back int
		want          []core.PercentRepairedMetric
	}{
		{0, 0, first}, {5, 5, first}, {6, 6, first}, {7, 1, second}, {7, 11, second}, {25, 61, second},
		{26, 11, second}, // as Java: neither step from since falls in the current ten minutes
		{40, 5, third}, {40, 60, third},
	} {
		at(c.minutes)
		if got := reader.GetPercentRepairedMetrics("c1", javaLastRun, clock.Now().Add(-time.Duration(c.back)*time.Minute).UnixMilli()); !reflect.DeepEqual(got, c.want) {
			t.Errorf("at +%d since %d min: %+v, want %+v", c.minutes, c.back, got, c.want)
		}
	}
	for name, got := range map[string][]core.PercentRepairedMetric{
		"another cluster":  reader.GetPercentRepairedMetrics("c2", javaLastRun, javaCreated.UnixMilli()),
		"another schedule": reader.GetPercentRepairedMetrics("c1", core.NewTimeUUID(), javaCreated.UnixMilli()),
		"in the future":    reader.GetPercentRepairedMetrics("c1", javaLastRun, clock.Now().Add(time.Hour).UnixMilli()),
	} {
		if got == nil || len(got) != 0 {
			t.Errorf("%s: %+v, want an empty list", name, got)
		}
	}
}

func TestMetricsDAO_failuresAreLogged(t *testing.T) {
	session := daoSession(t)
	d := NewMetricsDAO(session, testutil.NewFakeClock(javaCreated))
	log := captureLog(t)
	d.StorePercentRepairedMetric(core.PercentRepairedMetric{Cluster: "c", RepairScheduleID: javaLastRun, Node: "n"})
	if got := d.GetPercentRepairedMetrics("c", javaLastRun, javaCreated.UnixMilli()); len(got) != 1 || strings.Contains(log.String(), "Failed to") {
		t.Fatalf("stored %+v, logged %q", got, log)
	}
	mustExec(t, session, "DROP TABLE percent_repaired_by_schedule")
	d.StorePercentRepairedMetric(core.PercentRepairedMetric{Cluster: "c", RepairScheduleID: javaLastRun, Node: "n"})
	if !strings.Contains(log.String(), "Failed to store") || !strings.Contains(log.String(), javaLastRun.String()) {
		t.Errorf("store: logged %q", log)
	}
	log.Reset()
	if got := d.GetPercentRepairedMetrics("c", javaLastRun, javaCreated.UnixMilli()); got == nil || len(got) != 0 {
		t.Errorf("without the table: %+v, want an empty list", got)
	}
	if !strings.Contains(log.String(), "Failed to read") || !strings.Contains(log.String(), javaLastRun.String()) {
		t.Errorf("read: logged %q", log)
	}
}
