package e2e

import "testing"

const sampleScrape = `# HELP io_cassandrareaper_service_RepairRunner_segmentsDone Generated from Dropwizard metric import
# TYPE io_cassandrareaper_service_RepairRunner_segmentsDone gauge
io_cassandrareaper_service_RepairRunner_segmentsDone{cluster="testcluster",keyspace="ks",repairid="u1",} 12
io_cassandrareaper_service_RepairRunner_segmentsDone{cluster="testcluster",keyspace="other",repairid="u2",} 3.0
# HELP up whatever
# TYPE up gauge
up 1
`

func TestGaugeValue(t *testing.T) {
	cases := []struct {
		name   string
		labels map[string]string
		want   float64
		found  bool
	}{
		{"io_cassandrareaper_service_RepairRunner_segmentsDone", map[string]string{"keyspace": "ks", "repairid": "u1"}, 12, true},
		{"io_cassandrareaper_service_RepairRunner_segmentsDone", map[string]string{"keyspace": "other"}, 3, true},
		{"io_cassandrareaper_service_RepairRunner_segmentsDone", map[string]string{"keyspace": "none"}, 0, false},
		{"up", nil, 1, true},
		{"missing", nil, 0, false},
	}
	for _, c := range cases {
		got, found, err := GaugeValue([]byte(sampleScrape), c.name, c.labels)
		if err != nil || got != c.want || found != c.found {
			t.Errorf("GaugeValue(%s, %v) = %v, %v, %v; want %v, %v", c.name, c.labels, got, found, err, c.want, c.found)
		}
	}
}

func TestGaugeValue_badScrape(t *testing.T) {
	if _, _, err := GaugeValue([]byte("not { a sampleScrape"), "up", nil); err == nil {
		t.Error("GaugeValue on garbage: want an error")
	}
}
