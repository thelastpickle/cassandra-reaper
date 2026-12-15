package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// The Java-written database and Java's view of it (testdata/java-db, see its README).
const (
	javaDBDir    = "testdata/java-db"
	javaDBFile   = javaDBDir + "/reaper.db"
	javaDBGolden = javaDBDir + "/golden.json"
)

// golden is testdata/java-db/golden.json. Field names are the Go field names. JSON null decodes
// to the Go zero value, which is how Go storage reads a NULL column.
type golden struct {
	Clusters                  []goldenCluster           `json:"clusters"`
	RepairUnits               map[string]goldenUnit     `json:"repair_units"`
	RepairRuns                map[string]goldenRun      `json:"repair_runs"`
	RepairSchedules           map[string]goldenSchedule `json:"repair_schedules"`
	ClusterJmxRows            [][]rawCol                `json:"cluster_jmx_rows"`
	DiagEventSubscriptionRows [][]rawCol                `json:"diag_event_subscription_rows"`
}

type goldenCluster struct {
	Name        string
	Partitioner string
	SeedHosts   []string
	State       string
	LastContact string // "YYYY-MM-DD" or "MIN"
	// Java's view only: Go does not model JMX (decision 5); goldenOfCluster leaves them zero.
	JmxPort     int     `json:"jmxPort"`
	JmxUsername *string `json:"jmxUsername"`
}

type goldenUnit struct {
	ID                        string
	ClusterName, KeyspaceName string
	ColumnFamilies            []string
	IncrementalRepair         bool
	SubrangeIncrementalRepair bool
	Nodes, Datacenters        []string
	BlacklistedTables         []string
	RepairThreadCount         int
	Timeout                   int
}

type goldenRun struct {
	ID, RepairUnitID                            string
	ClusterName, Cause, Owner                   string
	RunState                                    string
	CreationTime, StartTime, EndTime, PauseTime *int64 // epoch millis, nil when absent
	Intensity                                   float64
	LastEvent                                   string
	SegmentCount                                int
	RepairParallelism                           string
	Tables                                      []string
	AdaptiveSchedule                            bool
	Segments                                    []goldenSegment `json:"segments"`
}

type goldenSegment struct {
	ID, RunID, RepairUnitID string
	TokenRange              goldenTokenRange
	FailCount               int
	State                   string
	CoordinatorHost         string
	StartTime, EndTime      *int64
	Replicas                map[string]string
	HostID                  string
}

type goldenTokenRange struct {
	BaseRange   [2]string
	TokenRanges [][2]string
	Replicas    map[string]string
}

type goldenSchedule struct {
	ID, RepairUnitID           string
	State                      string
	DaysBetween                int
	NextActivation             *int64
	RunHistory                 []string
	RepairParallelism          string
	Intensity                  float64
	CreationTime               *int64
	Owner                      string
	PauseTime                  *int64
	SegmentCountPerNode        int
	Adaptive                   bool
	PercentUnrepairedThreshold int
	LastRun                    string
}

func loadGolden(t *testing.T) golden {
	t.Helper()
	raw, err := os.ReadFile(javaDBGolden)
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

var (
	javaDBHashOnce sync.Once
	javaDBHash     string
)

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// copyJavaDB copies the fixture into a fresh directory and returns that directory. The fixture
// itself is never opened by storage; a cleanup checks that it is unchanged.
func copyJavaDB(t *testing.T) string {
	t.Helper()
	javaDBHashOnce.Do(func() { javaDBHash = fileSHA256(t, javaDBFile) })
	t.Cleanup(func() {
		if got := fileSHA256(t, javaDBFile); got != javaDBHash {
			t.Errorf("%s changed during the test: sha256 %s, was %s", javaDBFile, got, javaDBHash)
		}
	})
	dir := t.TempDir()
	src, err := os.ReadFile(javaDBFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "reaper.db"), src, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func openJavaDB(t *testing.T, dir string) *Storage {
	t.Helper()
	s, err := NewStorage(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// rawRows dumps table's cols, ordered by orderBy, from dir/reaper.db opened read-only, in the
// daocompat row format.
func rawRows(t *testing.T, dir, table string, cols []string, orderBy string) [][]rawCol {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, "reaper.db")+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sel := make([]string, 0, 2*len(cols))
	for _, c := range cols {
		sel = append(sel, "typeof("+c+")", c)
	}
	rows, err := db.Query(fmt.Sprintf("SELECT %s FROM %s ORDER BY %s", strings.Join(sel, ", "), table, orderBy))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][]rawCol
	for rows.Next() {
		types := make([]string, len(cols))
		vals := make([]any, len(cols))
		dest := make([]any, 2*len(cols))
		for i := range cols {
			dest[2*i], dest[2*i+1] = &types[i], &vals[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		row := make([]rawCol, len(cols))
		for i, c := range cols {
			v := vals[i]
			if b, ok := v.([]byte); ok {
				if types[i] == "blob" {
					v = hex.EncodeToString(b)
				} else {
					v = string(b)
				}
			}
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			row[i] = rawCol{Name: c, Type: types[i], Value: raw}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func colNames(row []rawCol) []string {
	names := make([]string, len(row))
	for i, c := range row {
		names[i] = c.Name
	}
	return names
}

// sameRawRows compares two dumps column by column as "type:value".
func sameRawRows(t *testing.T, label string, want, got [][]rawCol) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s: %d rows, want %d", label, len(got), len(want))
	}
	for i := range want {
		if len(want[i]) != len(got[i]) {
			t.Fatalf("%s row %d: %d columns, want %d", label, i, len(got[i]), len(want[i]))
		}
		for j := range want[i] {
			if w, g := want[i][j].text(t), got[i][j].text(t); w != g || want[i][j].Name != got[i][j].Name {
				t.Errorf("%s row %d column %s: got %s, want %s", label, i, want[i][j].Name, g, w)
			}
		}
	}
}

func goldenMillis(tm time.Time) *int64 {
	if tm.IsZero() {
		return nil
	}
	m := tm.UnixMilli()
	return &m
}

func goldenUUID(u core.UUID) string {
	if u.IsZero() {
		return ""
	}
	return u.String()
}

func goldenRange(r core.RingRange) [2]string {
	return [2]string{r.Start.String(), r.End.String()}
}

func goldenOfCluster(c core.Cluster) goldenCluster {
	last := "MIN"
	if !c.LastContact.IsZero() {
		last = c.LastContact.Format(time.DateOnly)
	}
	return goldenCluster{
		Name:        c.Name,
		Partitioner: c.Partitioner,
		SeedHosts:   c.SeedHosts,
		State:       c.State.String(),
		LastContact: last,
	}
}

func goldenOfUnit(u core.RepairUnit) goldenUnit {
	return goldenUnit{
		ID:                        goldenUUID(u.ID),
		ClusterName:               u.ClusterName,
		KeyspaceName:              u.KeyspaceName,
		ColumnFamilies:            u.ColumnFamilies,
		IncrementalRepair:         u.IncrementalRepair,
		SubrangeIncrementalRepair: u.SubrangeIncrementalRepair,
		Nodes:                     u.Nodes,
		Datacenters:               u.Datacenters,
		BlacklistedTables:         u.BlacklistedTables,
		RepairThreadCount:         u.RepairThreadCount,
		Timeout:                   u.Timeout,
	}
}

func goldenOfRun(r core.RepairRun) goldenRun {
	return goldenRun{
		ID:                goldenUUID(r.ID),
		RepairUnitID:      goldenUUID(r.RepairUnitID),
		ClusterName:       r.ClusterName,
		Cause:             r.Cause,
		Owner:             r.Owner,
		RunState:          r.RunState.String(),
		CreationTime:      goldenMillis(r.CreationTime),
		StartTime:         goldenMillis(r.StartTime),
		EndTime:           goldenMillis(r.EndTime),
		PauseTime:         goldenMillis(r.PauseTime),
		Intensity:         r.Intensity,
		LastEvent:         r.LastEvent,
		SegmentCount:      r.SegmentCount,
		RepairParallelism: r.RepairParallelism.String(),
		Tables:            r.Tables,
		AdaptiveSchedule:  r.AdaptiveSchedule,
	}
}

func goldenOfSegment(s core.RepairSegment) goldenSegment {
	ranges := make([][2]string, len(s.TokenRange.TokenRanges))
	for i, r := range s.TokenRange.TokenRanges {
		ranges[i] = goldenRange(r)
	}
	return goldenSegment{
		ID:           goldenUUID(s.ID),
		RunID:        goldenUUID(s.RunID),
		RepairUnitID: goldenUUID(s.RepairUnitID),
		TokenRange: goldenTokenRange{
			BaseRange:   goldenRange(s.TokenRange.BaseRange),
			TokenRanges: ranges,
			Replicas:    s.TokenRange.Replicas,
		},
		FailCount:       s.FailCount,
		State:           s.State.String(),
		CoordinatorHost: s.CoordinatorHost,
		StartTime:       goldenMillis(s.StartTime),
		EndTime:         goldenMillis(s.EndTime),
		Replicas:        s.Replicas,
		HostID:          goldenUUID(s.HostID),
	}
}

func goldenOfSchedule(s core.RepairSchedule) goldenSchedule {
	history := make([]string, len(s.RunHistory))
	for i, id := range s.RunHistory {
		history[i] = id.String()
	}
	return goldenSchedule{
		ID:                         goldenUUID(s.ID),
		RepairUnitID:               goldenUUID(s.RepairUnitID),
		State:                      s.State.String(),
		DaysBetween:                s.DaysBetween,
		NextActivation:             goldenMillis(s.NextActivation),
		RunHistory:                 history,
		RepairParallelism:          s.RepairParallelism.String(),
		Intensity:                  s.Intensity,
		CreationTime:               goldenMillis(s.CreationTime),
		Owner:                      s.Owner,
		PauseTime:                  goldenMillis(s.PauseTime),
		SegmentCountPerNode:        s.SegmentCountPerNode,
		Adaptive:                   s.Adaptive,
		PercentUnrepairedThreshold: s.PercentUnrepairedThreshold,
		LastRun:                    goldenUUID(s.LastRun),
	}
}

// alignSet prepares a set field for comparison. Go sorts sets when it writes them (RGO-08) and
// reads them back in stored order, while Java's read order depends on its Set type. When Java's
// order is sorted, Go must return the same order; otherwise both are compared sorted.
func alignSet(want, got *[]string) {
	if *want == nil {
		*want = []string{}
	}
	if *got == nil {
		*got = []string{}
	}
	if !slices.IsSorted(*want) {
		*want = slices.Sorted(slices.Values(*want))
		*got = slices.Sorted(slices.Values(*got))
	}
}

// diffFields reports every exported field of the two structs that differs, descending into
// nested structs. Nil and empty slices and maps are equal: both are an empty collection, and
// Java has no null collection on these paths.
func diffFields(t *testing.T, label string, want, got any) {
	t.Helper()
	wv, gv := reflect.ValueOf(want), reflect.ValueOf(got)
	for i := range wv.NumField() {
		f := wv.Type().Field(i)
		w, g := wv.Field(i).Interface(), gv.Field(i).Interface()
		if f.Type.Kind() == reflect.Struct {
			diffFields(t, label+"."+f.Name, w, g)
			continue
		}
		if (f.Type.Kind() == reflect.Slice || f.Type.Kind() == reflect.Map) &&
			wv.Field(i).Len() == 0 && gv.Field(i).Len() == 0 {
			continue
		}
		if !reflect.DeepEqual(w, g) {
			t.Errorf("%s.%s: got %s, want %s", label, f.Name, show(g), show(w))
		}
	}
}

func show(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func TestJavaDB_clusters(t *testing.T) {
	g := loadGolden(t)
	s := openJavaDB(t, copyJavaDB(t))
	clusters, err := s.ClusterDao().GetClusters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(clusters) != len(g.Clusters) {
		t.Fatalf("%d clusters, want %d", len(clusters), len(g.Clusters))
	}
	byName := map[string]core.Cluster{}
	for _, c := range clusters {
		byName[c.Name] = c
	}
	for _, want := range g.Clusters {
		c, ok := byName[want.Name]
		if !ok {
			t.Errorf("cluster %s missing", want.Name)
			continue
		}
		got := goldenOfCluster(c)
		want.JmxPort, want.JmxUsername = 0, nil // not modelled in Go (decision 5)
		alignSet(&want.SeedHosts, &got.SeedHosts)
		diffFields(t, "cluster "+want.Name, want, got)
	}
}

func TestJavaDB_repairUnits(t *testing.T) {
	g := loadGolden(t)
	s := openJavaDB(t, copyJavaDB(t))
	if len(g.RepairUnits) != 7 {
		t.Fatalf("golden has %d units, want 7", len(g.RepairUnits))
	}
	for _, name := range slices.Sorted(maps.Keys(g.RepairUnits)) {
		want := g.RepairUnits[name]
		u, err := s.RepairUnitDao().GetRepairUnit(context.Background(), core.MustParseUUID(want.ID))
		if err != nil {
			t.Fatalf("unit %s: %v", name, err)
		}
		got := goldenOfUnit(u)
		alignSet(&want.ColumnFamilies, &got.ColumnFamilies)
		alignSet(&want.Nodes, &got.Nodes)
		alignSet(&want.Datacenters, &got.Datacenters)
		alignSet(&want.BlacklistedTables, &got.BlacklistedTables)
		diffFields(t, "unit "+name, want, got)
	}
}

func TestJavaDB_repairRuns(t *testing.T) {
	g := loadGolden(t)
	s := openJavaDB(t, copyJavaDB(t))
	ctx := context.Background()
	if len(g.RepairRuns) != 7 {
		t.Fatalf("golden has %d runs, want one per RunState", len(g.RepairRuns))
	}
	for _, name := range slices.Sorted(maps.Keys(g.RepairRuns)) {
		want := g.RepairRuns[name]
		id := core.MustParseUUID(want.ID)
		r, ok, err := s.RepairRunDao().GetRepairRun(ctx, id)
		if err != nil || !ok {
			t.Fatalf("run %s: ok=%v err=%v", name, ok, err)
		}
		got := goldenOfRun(r)
		wantSegments := want.Segments
		want.Segments = nil
		alignSet(&want.Tables, &got.Tables)
		diffFields(t, "run "+name, want, got)

		segments, err := s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		compareSegments(t, "run "+name, wantSegments, segments)
	}
}

// compareSegments compares segments as a set keyed by ID.
func compareSegments(t *testing.T, label string, want []goldenSegment, got []core.RepairSegment) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: %d segments, want %d", label, len(got), len(want))
	}
	byID := map[string]core.RepairSegment{}
	for _, s := range got {
		byID[s.ID.String()] = s
	}
	for _, w := range want {
		s, ok := byID[w.ID]
		if !ok {
			t.Errorf("%s: segment %s missing", label, w.ID)
			continue
		}
		diffFields(t, label+" segment "+w.State, w, goldenOfSegment(s))
	}
}

func TestJavaDB_repairSchedules(t *testing.T) {
	g := loadGolden(t)
	s := openJavaDB(t, copyJavaDB(t))
	schedules, err := s.RepairScheduleDao().GetAllRepairSchedules(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(schedules) != 3 || len(g.RepairSchedules) != 3 {
		t.Fatalf("%d schedules, golden %d, want 3", len(schedules), len(g.RepairSchedules))
	}
	byID := map[string]core.RepairSchedule{}
	for _, sc := range schedules {
		byID[sc.ID.String()] = sc
	}
	for _, name := range slices.Sorted(maps.Keys(g.RepairSchedules)) {
		want := g.RepairSchedules[name]
		sc, ok := byID[want.ID]
		if !ok {
			t.Errorf("schedule %s missing", name)
			continue
		}
		diffFields(t, "schedule "+name, want, goldenOfSchedule(sc)) // RunHistory is a list: order matters
	}
}

func sqliteMaster(t *testing.T, dir string) [][]rawCol {
	t.Helper()
	return rawRows(t, dir, "sqlite_master", []string{"type", "name", "tbl_name", "sql"}, "type, name")
}

func TestJavaDB_schemaUnchangedOnOpen(t *testing.T) {
	dir := copyJavaDB(t)
	before := sqliteMaster(t, dir)
	if len(before) == 0 {
		t.Fatal("empty sqlite_master")
	}
	s, err := NewStorage(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	sameRawRows(t, "sqlite_master", before, sqliteMaster(t, dir))
}

func TestJavaDB_fixtureUntouched(t *testing.T) {
	before := fileSHA256(t, javaDBFile)
	dir := copyJavaDB(t)
	s := openJavaDB(t, dir)
	if _, err := s.ClusterDao().UpdateCluster(context.Background(), core.Cluster{
		Name: "seeds", SeedHosts: []string{"10.0.0.1"}, State: core.ClusterStateActive, LastContact: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if after := fileSHA256(t, javaDBFile); after != before {
		t.Fatalf("%s changed: sha256 %s, was %s", javaDBFile, after, before)
	}
	if fileSHA256(t, filepath.Join(dir, "reaper.db")) == before {
		t.Fatal("the copy was not written to, so this test proves nothing")
	}
}
