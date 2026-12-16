package metrics

import (
	"slices"
	"testing"
)

func TestMapName_mapperConfigs(t *testing.T) {
	const (
		rr  = "io.cassandrareaper.service.RepairRunner."
		rss = "io.cassandrareaper.service.RepairScheduleService."
		sr  = "io.cassandrareaper.service.SegmentRunner."
	)
	repair := []string{"cluster", "keyspace", "repairid"}
	cases := []struct {
		dotted     string
		wantName   string
		wantLabels []string
		wantValues []string
	}{
		{rr + "segmentsDone.c.k.u", rr + "segmentsDone", repair, []string{"c", "k", "u"}},
		{rr + "segmentsTotal.c.k.u", rr + "segmentsTotal", repair, []string{"c", "k", "u"}},
		{rr + "millisSinceLastRepair.c.k.u", rr + "millisSinceLastRepair",
			[]string{"cluster", "keyspace", "repairid", "runid"}, []string{"c", "k", "u", "u"}},
		{rss + "millisSinceLastRepairForSchedule.c.k.s", rss + "millisSinceLastRepairForSchedule",
			[]string{"cluster", "keyspace", "scheduleid"}, []string{"c", "k", "s"}},
		{rss + "unfulfilledRepairSchedule.c.k.s", rss + "unfulfilledRepairSchedule",
			[]string{"cluster", "keyspace", "scheduleid"}, []string{"c", "k", "s"}},
		{rr + "repairProgress.c.k.u", rr + "repairProgress", repair, []string{"c", "k", "u"}},
		{sr + "repairing.h.c.k", sr + "repairing", []string{"cluster", "host", "keyspace"}, []string{"c", "h", "k"}},
		{sr + "postpone.h.c.k", sr + "postpone", []string{"cluster", "host", "keyspace"}, []string{"c", "h", "k"}},
		{sr + "runRepair.h.c.k", sr + "runRepair", []string{"cluster", "host", "keyspace"}, []string{"c", "h", "k"}},
		// Segments may hold anything but a dot, including nothing.
		{rr + "segmentsDone.my-cluster..11111111-2222", rr + "segmentsDone", repair,
			[]string{"my-cluster", "", "11111111-2222"}},
	}
	for _, c := range cases {
		name, labels, values := mapName(c.dotted)
		if name != c.wantName || !slices.Equal(labels, c.wantLabels) || !slices.Equal(values, c.wantValues) {
			t.Errorf("mapName(%q) = %q %v %v, want %q %v %v", c.dotted, name, labels, values,
				c.wantName, c.wantLabels, c.wantValues)
		}
	}
}

func TestMapName_unmapped(t *testing.T) {
	cases := []string{
		// The per-cluster RepairRunner form has one segment fewer than the configs.
		"io.cassandrareaper.service.RepairRunner.segmentsDone.c.u",
		// One segment more.
		"io.cassandrareaper.service.SegmentRunner.postpone.h.c.k.x",
		"io.cassandrareaper.service.SegmentRunner.abort.127-0-0-1",
		// The glob's literal dots are not regexp wildcards.
		"ioXcassandrareaper.service.SegmentRunner.postpone.h.c.k",
	}
	for _, dotted := range cases {
		name, labels, values := mapName(dotted)
		if name != dotted || labels != nil || values != nil {
			t.Errorf("mapName(%q) = %q %v %v, want it unchanged with no labels", dotted, name, labels, values)
		}
	}
}

func TestSanitize(t *testing.T) {
	cases := map[string]string{
		"io.cassandrareaper.service.SegmentRunner.abort.127-0-0-1": "io_cassandrareaper_service_SegmentRunner_abort_127_0_0_1",
		"a:b_c": "a:b_c",
		"0abc9": "_abc9",
		"jvm.memory.pools.CodeHeap-'non-nmethods'.init": "jvm_memory_pools_CodeHeap__non_nmethods__init",
		"é":          "_",
		"\U0001F600": "__", // Java sanitises UTF-16 units: a surrogate pair is two.
		"":           "",
	}
	for in, want := range cases {
		if got := sanitize(in); got != want {
			t.Errorf("sanitize(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCompileGlob(t *testing.T) {
	re := compileGlob("a.*.b*c")
	for s, want := range map[string]bool{"a.x.bc": true, "a.x.byyc": true, "a..bc": true, "a.x.y.bc": false, "zа.x.bc": false, "a.x.bcd": false} {
		if got := re.MatchString(s); got != want {
			t.Errorf("glob a.*.b*c matches %q = %v, want %v", s, got, want)
		}
	}
}
