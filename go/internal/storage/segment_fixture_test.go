package storage

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// segmentFixture is testdata/segmentcompat/fixture.json, generated from Java (see its README).
type segmentFixture struct {
	Inputs []struct {
		Case     string            `json:"case"`
		Ranges   [][2]string       `json:"ranges"`
		Replicas map[string]string `json:"replicas"`
		HostID   string            `json:"host_id"`
		Update   *struct {
			CoordinatorHost string `json:"coordinator_host"`
			StartTime       int64  `json:"start_time"`
			EndTime         int64  `json:"end_time"`
			FailCount       int    `json:"fail_count"`
			State           string `json:"state"`
		} `json:"update"`
	} `json:"inputs"`
	Expected []struct {
		ID              string            `json:"id"`
		RunID           string            `json:"run_id"`
		RepairUnitID    string            `json:"repair_unit_id"`
		StartToken      string            `json:"start_token"`
		EndToken        string            `json:"end_token"`
		Ranges          [][2]string       `json:"ranges"`
		Replicas        map[string]string `json:"replicas"`
		State           string            `json:"state"`
		CoordinatorHost *string           `json:"coordinator_host"`
		StartTime       *int64            `json:"start_time"`
		EndTime         *int64            `json:"end_time"`
		FailCount       int               `json:"fail_count"`
		HostID          *string           `json:"host_id"`
	} `json:"expected"`
	ClusterRows       [][]rawCol `json:"cluster_rows"`
	RepairUnitRows    [][]rawCol `json:"repair_unit_rows"`
	RepairRunRows     [][]rawCol `json:"repair_run_rows"`
	RepairSegmentRows [][]rawCol `json:"repair_segment_rows"`
}

func loadSegmentFixture(t *testing.T) segmentFixture {
	t.Helper()
	raw, err := os.ReadFile("testdata/segmentcompat/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var f segmentFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// loadSegmentParents inserts Java's cluster, unit and run rows.
func loadSegmentParents(t *testing.T, db *DB, f segmentFixture) {
	t.Helper()
	for _, r := range f.ClusterRows {
		insertRawRow(t, db, "cluster", r)
	}
	for _, r := range f.RepairUnitRows {
		insertRawRow(t, db, "repair_unit", r)
	}
	for _, r := range f.RepairRunRows {
		insertRawRow(t, db, "repair_run", r)
	}
}

func fixtureRanges(t *testing.T, pairs [][2]string) []core.RingRange {
	t.Helper()
	out := make([]core.RingRange, len(pairs))
	for i, p := range pairs {
		r, err := core.ParseRingRange(p[0], p[1])
		if err != nil {
			t.Fatal(err)
		}
		out[i] = r
	}
	return out
}

func fixtureMillis(m *int64) time.Time {
	if m == nil {
		return time.Time{}
	}
	return time.UnixMilli(*m).UTC()
}

func TestSegmentFixture_javaRowsReadBack(t *testing.T) {
	f := loadSegmentFixture(t)
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		loadSegmentParents(t, db, f)
		for _, r := range f.RepairSegmentRows {
			insertRawRow(t, db, "repair_segment", r)
		}
		segs := NewRepairSegmentDAO(db, fakeLocks{})
		runID := core.MustParseUUID(f.Expected[0].RunID)
		got, err := segs.GetRepairSegmentsForRun(ctx, runID)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(f.Expected) {
			t.Fatalf("segments = %d, want %d", len(got), len(f.Expected))
		}
		for i, w := range f.Expected {
			ranges := fixtureRanges(t, w.Ranges)
			// Java's base range is the first token range (or start/end_token for the legacy row).
			if base := w.StartToken + "," + w.EndToken; base != w.Ranges[0][0]+","+w.Ranges[0][1] {
				t.Fatalf("%d: Java base %s is not the first range %v", i, base, w.Ranges[0])
			}
			seg, err := core.NewSegmentBuilder().WithTokenRanges(ranges).WithReplicas(w.Replicas).Build()
			if err != nil {
				t.Fatal(err)
			}
			state, err := core.ParseSegmentState(w.State)
			if err != nil {
				t.Fatal(err)
			}
			want := core.RepairSegment{
				ID:           core.MustParseUUID(w.ID),
				RunID:        core.MustParseUUID(w.RunID),
				RepairUnitID: core.MustParseUUID(w.RepairUnitID),
				TokenRange:   seg,
				FailCount:    w.FailCount,
				State:        state,
				StartTime:    fixtureMillis(w.StartTime),
				EndTime:      fixtureMillis(w.EndTime),
				Replicas:     maps.Clone(w.Replicas),
			}
			if w.CoordinatorHost != nil {
				want.CoordinatorHost = *w.CoordinatorHost
			}
			if w.HostID != nil {
				want.HostID = core.MustParseUUID(*w.HostID)
			}
			wantSegment(t, got[i], want)
			one, ok, err := segs.GetRepairSegment(ctx, runID, want.ID)
			if err != nil || !ok {
				t.Fatalf("GetRepairSegment(%v) = %v, %v", want.ID, ok, err)
			}
			wantSegment(t, one, want)
		}
	})
}

// sameJSONObject reports whether two JSON string-map columns hold the same map.
func sameJSONObject(t *testing.T, a, b rawCol) bool {
	t.Helper()
	if a.Type != "text" || b.Type != "text" {
		return a.text(t) == b.text(t)
	}
	var x, y map[string]string
	if err := json.Unmarshal([]byte(a.sqlValue(t).(string)), &x); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(b.sqlValue(t).(string)), &y); err != nil {
		t.Fatal(err)
	}
	return reflect.DeepEqual(x, y)
}

func TestSegmentFixture_goWritesMatchJava(t *testing.T) {
	f := loadSegmentFixture(t)
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		loadSegmentParents(t, db, f)
		segs := NewRepairSegmentDAO(db, fakeLocks{})
		runID := core.MustParseUUID(f.Expected[0].RunID)
		unitID := core.MustParseUUID(f.Expected[0].RepairUnitID)
		var builders []core.RepairSegmentBuilder
		for _, in := range f.Inputs {
			seg, err := core.NewSegmentBuilder().WithTokenRanges(fixtureRanges(t, in.Ranges)).WithReplicas(in.Replicas).Build()
			if err != nil {
				t.Fatal(err)
			}
			b := core.NewRepairSegmentBuilder(seg, unitID)
			if in.HostID != "" {
				b = b.WithHostID(core.MustParseUUID(in.HostID))
			}
			builders = append(builders, b)
		}
		if err := segs.AddRepairSegments(ctx, builders, runID); err != nil {
			t.Fatal(err)
		}
		added, err := segs.GetRepairSegmentsForRun(ctx, runID)
		if err != nil || len(added) != len(f.Inputs) {
			t.Fatalf("segments = %d, %v; want %d", len(added), err, len(f.Inputs))
		}
		for i, in := range f.Inputs {
			if in.Update == nil {
				continue
			}
			u := in.Update
			state, err := core.ParseSegmentState(u.State)
			if err != nil {
				t.Fatal(err)
			}
			s := mustBuildSegment(t, added[i].With().
				WithCoordinatorHost(u.CoordinatorHost).
				WithStartTime(time.UnixMilli(u.StartTime)).
				WithEndTime(time.UnixMilli(u.EndTime)).
				WithFailCount(u.FailCount).
				WithState(state))
			if ok, err := segs.UpdateRepairSegment(ctx, s); err != nil || !ok {
				t.Fatalf("%s: UpdateRepairSegment = %v, %v", in.Case, ok, err)
			}
		}
		for i, in := range f.Inputs {
			want := f.RepairSegmentRows[i]
			got := readRawRow(t, db, "repair_segment", want, "id = ?", uuidToBlob(added[i].ID))
			for j, w := range want {
				g := got[j]
				switch w.Name {
				case "id":
					if g.Type != "blob" || len(g.sqlValue(t).([]byte)) != 16 {
						t.Errorf("%s.id: Go %s", in.Case, g.text(t))
					}
				case "replicas":
					if !sameJSONObject(t, g, w) {
						t.Errorf("%s.replicas: Go %s, Java %s", in.Case, g.text(t), w.text(t))
					}
				default:
					if g.text(t) != w.text(t) {
						t.Errorf("%s.%s: Go %s, Java %s", in.Case, w.Name, g.text(t), w.text(t))
					}
				}
			}
		}
	})
}
