package api

// A keyspace that Java wrote, read and rewritten by Go, and one that Go wrote, read by Java. The
// Java side was captured by capture.sh of the directory javaKeyspace; the last test runs Java, and
// needs its jar: REAPER_JAVA_JAR=<jar> (JAVA_HOME for a java that is not in PATH).

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage/cassandra"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
)

const (
	javaKeyspace = "../storage/cassandra/testdata/java"
	javaJarVar   = "REAPER_JAVA_JAR"
)

// jsonLines reads a file of one JSON object per line.
func jsonLines[T any](t *testing.T, file string) []T {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(javaKeyspace, file))
	if err != nil {
		t.Fatal(err)
	}
	var out []T
	for line := range strings.Lines(string(b)) {
		var v T
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	return out
}

// javaTables are the tables of the capture.
func javaTables(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(javaKeyspace, "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for _, f := range files {
		if table := strings.TrimSuffix(filepath.Base(f), ".jsonl"); table != "api" {
			tables = append(tables, table)
		}
	}
	if len(tables) != 9 {
		t.Fatalf("tables = %q, want 9", tables)
	}
	return tables
}

// openKeyspace opens the Cassandra storage on a new keyspace, which Go initialises.
func openKeyspace(t *testing.T) (*cassandra.Storage, string) {
	t.Helper()
	keyspace := cassandratest.Keyspace(t)
	host, port := cassandraNode(t)
	s, err := cassandra.Open(context.Background(), config.Cassandra{SessionKeyspaceName: keyspace, RequestTimeout: 30 * time.Second,
		ContactPoints: []config.ContactPoint{{Host: host, Port: port}}, Schema: config.SchemaOptions{AgreementTimeout: 10 * time.Second}},
		cassandra.Options{InstanceID: core.NewTimeUUID(), HangingRepairTimeoutMins: 30})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, keyspace
}

func cassandraNode(t *testing.T) (string, int) {
	t.Helper()
	host, portText, err := net.SplitHostPort(cassandratest.Addr(t))
	if err != nil {
		return cassandratest.Addr(t), 9042
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	return host, port
}

// loadJavaKeyspace opens the storage on the rows that Java wrote.
func loadJavaKeyspace(t *testing.T) (*cassandra.Storage, *gocql.Session, string) {
	t.Helper()
	s, keyspace := openKeyspace(t)
	session := cassandratest.Session(t)
	for _, table := range javaTables(t) {
		for _, row := range jsonLines[map[string]json.RawMessage](t, table+".jsonl") {
			// The null columns stay out: a run without segments has no segment_id, a key.
			var columns []string
			var values []any
			for _, column := range slices.Sorted(maps.Keys(row)) {
				if value := string(row[column]); value != "null" {
					columns, values = append(columns, column), append(values, value)
				}
			}
			insert := fmt.Sprintf("INSERT INTO %s.%s (%s) VALUES (fromJson(?)%s)", keyspace, table, strings.Join(columns, ", "),
				strings.Repeat(", fromJson(?)", len(columns)-1))
			if err := session.Query(insert, values...).Exec(); err != nil {
				t.Fatalf("%s: %q: %v", insert, values, err)
			}
		}
	}
	return s, session, keyspace
}

// keyspaceRows are the rows of the captured tables, sorted.
func keyspaceRows(t *testing.T, session *gocql.Session, keyspace string) map[string][]string {
	t.Helper()
	rows := map[string][]string{}
	for _, table := range javaTables(t) {
		iter := session.Query("SELECT JSON * FROM " + keyspace + "." + table).Iter()
		var row string
		for iter.Scan(&row) {
			rows[table] = append(rows[table], row)
		}
		if err := iter.Close(); err != nil {
			t.Fatal(err)
		}
		slices.Sort(rows[table])
	}
	return rows
}

// javaAnswer is what Java's API answered to GET path.
type javaAnswer struct {
	Path   string `json:"path"`
	Status int    `json:"status"`
	Body   any    `json:"body"`
}

// answeredAt is the current_time of the first run of the answer, zero without one.
func (a javaAnswer) answeredAt(t *testing.T) time.Time {
	t.Helper()
	body := a.Body
	if l, ok := body.([]any); ok && len(l) > 0 {
		body = l[0]
	}
	run, _ := body.(map[string]any)
	text, ok := run["current_time"].(string)
	if !ok {
		return time.Time{}
	}
	at, err := time.Parse(time.RFC3339, text)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

// noSegments is the known difference: Java fails on the segments of a run that has none
// (NullPointerException), Go answers an empty list.
func (a javaAnswer) noSegments() bool {
	return a.Status == http.StatusInternalServerError && strings.HasSuffix(a.Path, "/segments")
}

// sameJSON compares java, value by value, with early and late: Go's answers at the start and at the
// end of the second in which Java answered. It returns the first difference, or "".
func sameJSON(path string, java, early, late any) string {
	if reflect.DeepEqual(java, early) || reflect.DeepEqual(java, late) {
		return ""
	}
	switch j := java.(type) {
	case map[string]any:
		e, okE := early.(map[string]any)
		l, okL := late.(map[string]any)
		if okE && okL && slices.Equal(slices.Sorted(maps.Keys(j)), slices.Sorted(maps.Keys(e))) {
			for _, k := range slices.Sorted(maps.Keys(j)) {
				if diff := sameJSON(path+"."+k, j[k], e[k], l[k]); diff != "" {
					return diff
				}
			}
			return ""
		}
	case string:
		// The estimated end moves several seconds in the second of the answer.
		e, okE := early.(string)
		l, okL := late.(string)
		if _, err := time.Parse(time.RFC3339, j); err == nil && okE && okL && e <= j && j <= l {
			return ""
		}
	case []any:
		e, okE := early.([]any)
		l, okL := late.([]any)
		if okE && okL && len(j) == len(e) && len(j) == len(l) {
			for i := range j {
				if diff := sameJSON(fmt.Sprintf("%s[%d]", path, i), j[i], e[i], l[i]); diff != "" {
					return diff
				}
			}
			return ""
		}
	}
	return fmt.Sprintf("%s = %v, want %v", path, early, java)
}

// compareWithGo checks that Go's API on s answers as Java did.
func compareWithGo(t *testing.T, s *cassandra.Storage, answers []javaAnswer) {
	t.Helper()
	e := newResourceServer(t, func(o *Options) { o.Storage, o.App.Storage = s, s })
	for _, java := range answers {
		get := func(at time.Time) any {
			if !at.IsZero() {
				e.clock.Set(at)
			}
			got := e.do("GET", java.Path, nil)
			var body any
			if err := json.Unmarshal(got.Body, &body); err != nil {
				t.Errorf("%s: %v in %s", java.Path, err, got.Body)
			}
			if got.StatusCode != http.StatusOK || java.Status != http.StatusOK && !java.noSegments() {
				t.Errorf("%s: status %d, Java %d", java.Path, got.StatusCode, java.Status)
			}
			return body
		}
		at := java.answeredAt(t)
		early, late := get(at), get(at.Add(time.Second-time.Millisecond))
		if java.noSegments() {
			java.Body = []any{}
		}
		if diff := sameJSON("", java.Body, early, late); diff != "" {
			t.Errorf("%s%s", java.Path, diff)
		}
	}
}

func TestJavaKeyspace_goAnswersAsJava(t *testing.T) {
	s, _, _ := loadJavaKeyspace(t)
	answers := jsonLines[javaAnswer](t, "api.jsonl")
	if len(answers) != 31 {
		t.Fatalf("%d answers, want 31", len(answers))
	}
	compareWithGo(t, s, answers)
}

// javaEntities is everything that the storage holds.
type javaEntities struct {
	clusters  []core.Cluster
	units     map[core.UUID]core.RepairUnit
	runs      []core.RepairRun // oldest first
	segments  map[core.UUID][]core.RepairSegment
	schedules []core.RepairSchedule // oldest first
}

func readEntities(t *testing.T, s *cassandra.Storage) javaEntities {
	t.Helper()
	ctx := context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	e := javaEntities{units: map[core.UUID]core.RepairUnit{}, segments: map[core.UUID][]core.RepairSegment{}}
	var err error
	e.clusters, err = s.ClusterDao().GetClusters(ctx)
	must(err)
	for _, c := range e.clusters {
		runs, err := s.RepairRunDao().GetRepairRunsForCluster(ctx, c.Name, 100)
		must(err)
		e.runs = append(e.runs, runs...)
	}
	slices.SortFunc(e.runs, func(a, b core.RepairRun) int { return a.CreationTime.Compare(b.CreationTime) })
	e.schedules, err = s.RepairScheduleDao().GetAllRepairSchedules(ctx)
	must(err)
	slices.SortFunc(e.schedules, func(a, b core.RepairSchedule) int { return strings.Compare(a.Owner, b.Owner) })
	for _, r := range e.runs {
		e.segments[r.ID], err = s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, r.ID)
		must(err)
		e.units[r.RepairUnitID], err = s.RepairUnitDao().GetRepairUnit(ctx, r.RepairUnitID)
		must(err)
	}
	if len(e.clusters) != 2 || len(e.units) != 4 || len(e.runs) != 8 || len(e.schedules) != 3 {
		t.Fatalf("read %d clusters, %d units, %d runs, %d schedules", len(e.clusters), len(e.units), len(e.runs), len(e.schedules))
	}
	return e
}

// Writing back what Go read changes no row, neither of the tables that Go writes (whose columns hold
// more than Go knows: JMX credentials) nor of those it does not read (events, snapshots).
func TestJavaKeyspace_goKeepsTheRows(t *testing.T) {
	s, session, keyspace := loadJavaKeyspace(t)
	ctx := context.Background()
	before := keyspaceRows(t, session, keyspace)
	for table, rows := range before {
		if want := len(jsonLines[any](t, table+".jsonl")); len(rows) != want {
			t.Errorf("%s: loaded %d rows of %d", table, len(rows), want)
		}
	}
	e := readEntities(t, s)
	wrote := func(ok bool, err error) {
		t.Helper()
		if err != nil || !ok {
			t.Errorf("update = %v, %v", ok, err)
		}
	}
	for _, c := range e.clusters {
		wrote(s.ClusterDao().UpdateCluster(ctx, c))
	}
	for _, u := range e.units {
		wrote(true, s.RepairUnitDao().UpdateRepairUnit(ctx, u))
	}
	for _, r := range e.runs {
		wrote(s.RepairRunDao().UpdateRepairRun(ctx, r))
		for _, segment := range e.segments[r.ID] {
			wrote(s.RepairSegmentDao().UpdateRepairSegmentUnsafe(ctx, segment))
		}
	}
	for _, schedule := range e.schedules {
		wrote(s.RepairScheduleDao().UpdateRepairSchedule(ctx, schedule))
	}
	after := keyspaceRows(t, session, keyspace)
	for table := range before {
		if !slices.Equal(before[table], after[table]) {
			t.Errorf("%s:\nbefore %s\nafter  %s", table, strings.Join(before[table], "\n"), strings.Join(after[table], "\n"))
		}
	}
}

// copyEntities stores e through Go's DAOs, and returns the new ids by the old ones.
func copyEntities(t *testing.T, s *cassandra.Storage, e javaEntities) map[string]string {
	t.Helper()
	ctx := context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ids, units, runs := map[string]string{}, map[core.UUID]core.UUID{}, map[core.UUID]core.UUID{}
	for _, c := range e.clusters {
		_, err := s.ClusterDao().AddCluster(ctx, c)
		must(err)
	}
	for id, u := range e.units {
		added, err := s.RepairUnitDao().AddRepairUnit(ctx, u.With())
		must(err)
		units[id], ids[id.String()] = added.ID, added.ID.String()
	}
	for _, r := range e.runs {
		b := r.With()
		b.RepairUnitID = units[r.RepairUnitID]
		var segments []core.RepairSegmentBuilder
		for _, old := range e.segments[r.ID] {
			segments = append(segments, core.NewRepairSegmentBuilder(old.TokenRange, b.RepairUnitID))
		}
		added, err := s.RepairRunDao().AddRepairRun(ctx, b, segments)
		must(err)
		runs[r.ID], ids[r.ID.String()] = added.ID, added.ID.String()
		stored, err := s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, added.ID)
		must(err)
		for _, segment := range stored {
			i := slices.IndexFunc(e.segments[r.ID], func(old core.RepairSegment) bool { return old.StartToken().Cmp(segment.StartToken()) == 0 })
			old := e.segments[r.ID][i]
			ids[old.ID.String()] = segment.ID.String()
			old.ID, old.RunID, old.RepairUnitID = segment.ID, segment.RunID, segment.RepairUnitID
			_, err := s.RepairSegmentDao().UpdateRepairSegmentUnsafe(ctx, old)
			must(err)
		}
	}
	for _, schedule := range e.schedules {
		b := schedule.With().WithLastRun(runs[schedule.LastRun])
		b.RepairUnitID = units[schedule.RepairUnitID]
		history := []core.UUID{}
		for _, run := range schedule.RunHistory {
			history = append(history, runs[run])
		}
		added, err := s.RepairScheduleDao().AddRepairSchedule(ctx, b.WithRunHistory(history))
		must(err)
		ids[schedule.ID.String()] = added.ID.String()
	}
	return ids
}

// startJava starts Java Reaper on keyspace and returns its URL and its log so far. It does not touch
// what is stored after its start, see capture.sh.
func startJava(t *testing.T, jar, keyspace string) (url, log string) {
	t.Helper()
	template, err := os.ReadFile(filepath.Join(javaKeyspace, "reaper.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	_, cqlPort := cassandraNode(t)
	port, adminPort := freePort(t), freePort(t)
	dir := t.TempDir()
	file, logFile := filepath.Join(dir, "reaper.yaml"), filepath.Join(dir, "reaper.log")
	text := strings.NewReplacer("@KEYSPACE@", keyspace, "@CQL_PORT@", strconv.Itoa(cqlPort), "@PORT@", port, "@ADMIN_PORT@", adminPort).Replace(string(template))
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := os.Create(logFile)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Close() }()
	java := "java"
	if home := os.Getenv("JAVA_HOME"); home != "" {
		java = filepath.Join(home, "bin", "java")
	}
	cmd := exec.Command(java, "-Duser.timezone=UTC", "-Dio.cassandrareaper.service.SchedulingManager.period_seconds=86400", "-jar", jar, "server", file)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	for range 120 {
		time.Sleep(time.Second)
		b, err := os.ReadFile(logFile)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), "Reaper is ready to get things done") {
			time.Sleep(3 * time.Second) // it looks for schedules once
			return "http://127.0.0.1:" + port, string(b)
		}
	}
	b, _ := os.ReadFile(logFile)
	t.Fatalf("Java does not start: %s", b)
	return "", ""
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}

// timeless is an answer without what depends on when it was given.
func timeless(v any) any {
	switch v := v.(type) {
	case []any:
		out := make([]any, len(v))
		for i := range v {
			out[i] = timeless(v[i])
		}
		return out
	case map[string]any:
		out := map[string]any{}
		for k := range v {
			out[k] = timeless(v[k])
		}
		delete(out, "current_time")
		delete(out, "estimated_time_of_arrival")
		if v["end_time"] == nil {
			delete(out, "duration")
		}
		return out
	}
	return v
}

func sortByOwner(answer any) {
	if l, ok := answer.([]any); ok {
		slices.SortFunc(l, func(a, b any) int {
			return strings.Compare(a.(map[string]any)["owner"].(string), b.(map[string]any)["owner"].(string))
		})
	}
}

// Java, on a keyspace that Go created and filled with what Java had written, answers what it had
// answered then, and what Go answers.
func TestGoKeyspace_javaAnswersAsOnItsOwn(t *testing.T) {
	jar := os.Getenv(javaJarVar)
	if jar == "" {
		t.Skip(javaJarVar + " is not set")
	}
	source, _, _ := loadJavaKeyspace(t)
	s, keyspace := openKeyspace(t)
	url, log := startJava(t, jar, keyspace)
	if !strings.Contains(log, "Keyspace Optional["+keyspace+"] already at schema version 34") || strings.Contains(log, "Starting db migration") {
		t.Errorf("Java does not take Go's schema for its own: %s", log)
	}
	ids := copyEntities(t, s, readEntities(t, source))
	time.Sleep(11 * time.Second) // Java caches the clusters for 10 s

	pairs := make([]string, 0, 2*len(ids))
	for from, to := range ids {
		pairs = append(pairs, from, to)
	}
	renamed := strings.NewReplacer(pairs...)
	var answers []javaAnswer
	for _, recorded := range jsonLines[json.RawMessage](t, "api.jsonl") {
		var want javaAnswer
		if err := json.Unmarshal([]byte(renamed.Replace(string(recorded))), &want); err != nil {
			t.Fatal(err)
		}
		resp, err := http.Get(url + want.Path)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		got := javaAnswer{Path: want.Path, Status: resp.StatusCode}
		if err := json.Unmarshal(body, &got.Body); err != nil {
			t.Fatalf("%s: %v in %s", want.Path, err, body)
		}
		if got.Status != want.Status {
			t.Errorf("%s: status %d, %d on Java's keyspace", want.Path, got.Status, want.Status)
		}
		answer, on := timeless(got.Body), timeless(want.Body)
		if strings.HasPrefix(want.Path, "/repair_schedule") {
			sortByOwner(answer) // their order is that of the ids, which are new
			sortByOwner(on)
		}
		if diff := sameJSON("", on, answer, answer); diff != "" && !want.noSegments() {
			t.Errorf("%s on Go's keyspace%s", want.Path, diff)
		}
		answers = append(answers, got)
	}
	compareWithGo(t, s, answers)
}
