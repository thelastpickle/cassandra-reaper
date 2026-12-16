package api

// Port of ClusterResourceTest. Java calls the resource methods directly with a mocked UriInfo;
// these tests send HTTP requests through the whole app chain. Java's Mockito stubs of the JMX
// proxy behind ClusterFacade (getClusterName, getPartitioner, getLiveNodes, getKeyspaces,
// getTablesForKeyspace) become FakeClusterFacade …Fn overrides.
//
// Java's add/modify tests send JMX credentials through a mocked Cryptograph that encrypts them.
// Go has no encryption, so non-blank credentials are always refused
// (testFailAddingJmxCredentialsWithoutEncryptionConfigured); the ported tests send the seed host
// without credentials, through the query endpoints, and drop the assertions on the stored
// credentials (JMX is not ported).

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// The constants of ClusterResourceTest.
const (
	crtClusterName = "testcluster"
	crtPartitioner = "org.apache.cassandra.dht.RandomPartitioner"
	crtSeedHost    = "TestHost"
	crtIDoExist    = "i_do_exist"
	crtIDontExist  = "i_dont_exist"
	crtJmxUsername = "foo"
	crtJmxPassword = "bar"
	crtSTCS        = "SizeTieredCompactionStrategy"
)

// newClusterResourceEnv is Java's initMocks: the node answers CLUSTER_NAME and PARTITIONER;
// getLiveNodes answers liveNodes (nil: Mockito's empty list) for both of the facade's
// live-node calls.
func newClusterResourceEnv(t *testing.T, liveNodes ...string) *resourceEnv {
	t.Helper()
	e := newResourceServer(t)
	e.facade.GetClusterNameFn = func(context.Context, core.Cluster, []string) (string, error) { return crtClusterName, nil }
	e.facade.GetPartitionerFn = func(context.Context, core.Cluster, []string) (string, error) { return crtPartitioner, nil }
	e.setLiveNodes(liveNodes...)
	return e
}

// setLiveNodes stubs getLiveNodes, with and without explicit endpoints.
func (e *resourceEnv) setLiveNodes(nodes ...string) {
	e.facade.Stub(func(f *enginetest.FakeClusterFacade) {
		f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return slices.Clone(nodes), nil }
		f.GetLiveNodesEndpointsFn = func(context.Context, core.Cluster, []string) ([]string, error) {
			return slices.Clone(nodes), nil
		}
	})
}

func (e *resourceEnv) addCluster(t *testing.T, name string, state core.ClusterState, seeds ...string) {
	t.Helper()
	c, err := core.NewClusterBuilder().WithName(name).WithPartitioner(crtPartitioner).
		WithSeedHosts(seeds).WithState(state).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.app.Storage.ClusterDao().AddCluster(context.Background(), c); err != nil {
		t.Fatal(err)
	}
}

func (e *resourceEnv) cluster(t *testing.T, name string) core.Cluster {
	t.Helper()
	c, err := e.app.Storage.ClusterDao().GetCluster(context.Background(), name)
	if err != nil {
		t.Fatalf("Did not find expected cluster: %v", err)
	}
	return c
}

func (e *resourceEnv) clusterCount(t *testing.T) int {
	t.Helper()
	cs, err := e.app.Storage.ClusterDao().GetClusters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return len(cs)
}

func (e *resourceEnv) runCount(t *testing.T, cluster string) int {
	t.Helper()
	runs, err := e.app.Storage.RepairRunDao().GetRepairRunsForCluster(context.Background(), cluster, 1)
	if err != nil {
		t.Fatal(err)
	}
	return len(runs)
}

// postCluster is POST /cluster?seedHost=…
func (e *resourceEnv) postCluster(seedHost string) capturedResponse {
	return e.do("POST", "/cluster?"+url.Values{"seedHost": {seedHost}}.Encode(), nil)
}

// putCluster is PUT /cluster/{name}?seedHost=…
func (e *resourceEnv) putCluster(name, seedHost string) capturedResponse {
	return e.do("PUT", "/cluster/"+url.PathEscape(name)+"?"+url.Values{"seedHost": {seedHost}}.Encode(), nil)
}

// postForm sends form to path.
func (e *resourceEnv) postForm(method, path string, form url.Values) capturedResponse {
	return e.do(method, path, strings.NewReader(form.Encode()), "Content-Type", "application/x-www-form-urlencoded")
}

func wantStatus(t *testing.T, got capturedResponse, status int) {
	t.Helper()
	if got.StatusCode != status {
		t.Fatalf("status = %d, want %d (body %q)", got.StatusCode, status, got.Body)
	}
}

func wantLocationEnds(t *testing.T, got capturedResponse, suffix string) {
	t.Helper()
	if loc := got.Header.Get("Location"); !strings.HasSuffix(loc, suffix) {
		t.Errorf("Location = %q, want a suffix %q", loc, suffix)
	}
}

func TestClusterResource_testParseSeedHost(t *testing.T) {
	got := parseSeedHosts("127.0.0.1 , 127.0.0.2,  127.0.0.3")
	if want := []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}; !slices.Equal(got, want) {
		t.Errorf("parseSeedHosts = %q, want %q", got, want)
	}
}

func TestClusterResource_testParseSeedHostWithClusterName(t *testing.T) {
	got := parseSeedHosts("127.0.0.1@cluster1 , 127.0.0.2@cluster1,  127.0.0.3@cluster1")
	if want := []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}; !slices.Equal(got, want) {
		t.Errorf("parseSeedHosts = %q, want %q", got, want)
	}
}

func TestClusterResource_testParseClusterNameInSeedHost(t *testing.T) {
	got, ok, err := parseClusterNameFromSeedHost("127.0.0.1@cluster one , 127.0.0.2@cluster one,  127.0.0.3@cluster one")
	if !ok || err != nil || got != "cluster one" {
		t.Errorf("parseClusterNameFromSeedHost = %q, %v, %v", got, ok, err)
	}
}

func TestClusterResource_parseSeedHostsGoExtra(t *testing.T) {
	for in, want := range map[string][]string{
		"b, a, b":          {"a", "b"},
		"a@x@y":            {"a"},
		"127.0.0.1@foo":    {"127.0.0.1"},
		"a,,b":             {"", "a", "b"},
		" a ":              {"a"},
		"host:9042, other": {"host:9042", "other"},
		"a,":               {"a"}, // Java's String.split drops trailing empty strings
		"a, ,":             {"", "a"},
		",":                nil,
		"":                 {""},
	} {
		if got := parseSeedHosts(in); !slices.Equal(got, want) {
			t.Errorf("parseSeedHosts(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"a@x@y":       "x",
		" a@x , b@z ": "x",
		"a@":          "",
	} {
		got, ok, err := parseClusterNameFromSeedHost(in)
		if got != want || !ok || err != nil {
			t.Errorf("parseClusterNameFromSeedHost(%q) = %q, %v, %v; want %q", in, got, ok, err, want)
		}
	}
	if _, ok, err := parseClusterNameFromSeedHost("127.0.0.1"); ok || err != nil {
		t.Error("a name without @")
	}
	// Java: Iterables.get(split of the first host, 1) on a first host without @ throws
	// IndexOutOfBoundsException.
	if _, _, err := parseClusterNameFromSeedHost("a, b@z"); err == nil {
		t.Error("no error for a first host without @")
	}
}

func TestClusterResource_testAddCluster(t *testing.T) {
	e := newClusterResourceEnv(t)

	got := e.postCluster(crtSeedHost)

	wantStatus(t, got, http.StatusCreated)
	if len(got.Body) != 0 {
		t.Errorf("body = %q, want none", got.Body)
	}
	wantLocationEnds(t, got, "/cluster/"+crtClusterName)
	if n := e.clusterCount(t); n != 1 {
		t.Fatalf("clusters = %d, want 1", n)
	}
	cluster := e.cluster(t, crtClusterName)
	if n := e.runCount(t, cluster.Name); n != 0 {
		t.Errorf("runs = %d", n)
	}
	if cluster.Name != crtClusterName {
		t.Errorf("name = %q", cluster.Name)
	}
	if !slices.Equal(cluster.SeedHosts, []string{crtSeedHost}) {
		t.Errorf("seed hosts = %q", cluster.SeedHosts)
	}
	// Go only: the stored state, partitioner and last contact Java's findClusterWithSeedHost sets.
	if cluster.State != core.ClusterStateActive || cluster.Partitioner != crtPartitioner ||
		!cluster.LastContact.Equal(enginetest.FixedNow.Truncate(24*time.Hour)) {
		t.Errorf("cluster = %+v", cluster)
	}
}

func TestClusterResource_testAddExistingCluster(t *testing.T) {
	e := newClusterResourceEnv(t, crtSeedHost)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)

	got := e.postCluster(crtSeedHost)

	wantStatus(t, got, http.StatusNoContent)
	wantLocationEnds(t, got, "/cluster/"+crtClusterName)
	if n := e.clusterCount(t); n != 1 {
		t.Fatalf("clusters = %d, want 1", n)
	}
	cluster := e.cluster(t, crtClusterName)
	if n := e.runCount(t, cluster.Name); n != 0 {
		t.Errorf("runs = %d", n)
	}
	if cluster.Name != crtClusterName || !slices.Equal(cluster.SeedHosts, []string{crtSeedHost}) {
		t.Errorf("cluster = %+v", cluster)
	}
}

func TestClusterResource_testAddExistingClusterWithClusterName(t *testing.T) {
	e := newClusterResourceEnv(t, crtSeedHost)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)

	got := e.putCluster(crtClusterName, crtSeedHost)

	wantStatus(t, got, http.StatusNoContent)
	wantLocationEnds(t, got, "/cluster/"+crtClusterName)
	if n := e.clusterCount(t); n != 1 {
		t.Fatalf("clusters = %d, want 1", n)
	}
	cluster := e.cluster(t, crtClusterName)
	if n := e.runCount(t, cluster.Name); n != 0 {
		t.Errorf("runs = %d", n)
	}
	if cluster.Name != crtClusterName || !slices.Equal(cluster.SeedHosts, []string{crtSeedHost}) {
		t.Errorf("cluster = %+v", cluster)
	}
}

func TestClusterResource_testFailAddingJmxCredentialsWithoutEncryptionConfigured(t *testing.T) {
	e := newResourceServer(t) // Java: mock(ClusterFacade.class), never reached

	got := e.postForm("POST", "/cluster/auth", url.Values{
		"seedHost": {crtSeedHost}, "jmxPort": {"7199"}, "jmxUsername": {crtJmxUsername}, "jmxPassword": {crtJmxPassword},
	})

	wantStatus(t, got, http.StatusBadRequest)
	if string(got.Body) != "Unable to store JMX Credentials without first enabling encryption in the reaper configuration" {
		t.Errorf("body = %q", got.Body)
	}
	if e.facade.CallCount("GetClusterName") != 0 {
		t.Error("the node was contacted")
	}
}

// modifyClusterSeeds is the shared body of testModifyClusterSeeds and
// testModifyClusterSeedsWithClusterName: the second request goes through second.
func modifyClusterSeeds(t *testing.T, second func(e *resourceEnv) capturedResponse) {
	e := newClusterResourceEnv(t)
	wantStatus(t, e.postCluster(crtSeedHost), http.StatusCreated)

	e.setLiveNodes(crtSeedHost+"1", crtSeedHost)

	got := second(e)
	wantStatus(t, got, http.StatusOK)
	wantLocationEnds(t, got, "/cluster/"+crtClusterName)
	if n := e.clusterCount(t); n != 1 {
		t.Fatalf("clusters = %d, want 1", n)
	}
	cluster := e.cluster(t, crtClusterName)
	if len(cluster.SeedHosts) != 2 || !slices.Contains(cluster.SeedHosts, crtSeedHost+"1") {
		t.Errorf("seed hosts = %q", cluster.SeedHosts)
	}

	got = e.putCluster(crtClusterName, crtSeedHost+"1")
	wantStatus(t, got, http.StatusNoContent)
	wantLocationEnds(t, got, "/cluster/"+cluster.Name)
}

func TestClusterResource_testModifyClusterSeeds(t *testing.T) {
	modifyClusterSeeds(t, func(e *resourceEnv) capturedResponse { return e.postCluster(crtSeedHost + "1") })
}

func TestClusterResource_testModifyClusterSeedsWithClusterName(t *testing.T) {
	modifyClusterSeeds(t, func(e *resourceEnv) capturedResponse { return e.putCluster(crtClusterName, crtSeedHost+"1") })
}

// stubAutoScheduling is the setup of the auto-scheduling tests: one keyspace with one STCS
// table, auto-scheduling on with the first schedule a minute away.
func stubAutoScheduling(e *resourceEnv) {
	e.facade.GetKeyspacesFn = func(context.Context, core.Cluster) ([]string, error) { return []string{"keyspace1"}, nil }
	e.facade.GetTablesForKeyspaceFn = func(_ context.Context, _ core.Cluster, ks string) ([]core.Table, error) {
		if ks != "keyspace1" {
			return nil, nil
		}
		return []core.Table{core.NewTable("table1", crtSTCS)}, nil
	}
	e.app.Config.AutoScheduling.Enabled = true
	e.app.Config.AutoScheduling.TimeBeforeFirstSchedule = time.Minute
}

func (e *resourceEnv) wantSchedules(t *testing.T, all, forKeyspace1 int) {
	t.Helper()
	ctx := context.Background()
	got, err := e.app.Storage.RepairScheduleDao().GetAllRepairSchedules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != all {
		t.Errorf("schedules = %d, want %d", len(got), all)
	}
	got, err = e.app.Storage.RepairScheduleDao().GetRepairSchedulesForClusterAndKeyspace(ctx, crtClusterName, "keyspace1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != forKeyspace1 {
		t.Errorf("schedules of keyspace1 = %d, want %d", len(got), forKeyspace1)
	}
}

func TestClusterResource_addingAClusterAutomaticallySetupSchedulingRepairsWhenEnabled(t *testing.T) {
	e := newClusterResourceEnv(t, crtSeedHost)
	stubAutoScheduling(e)

	got := e.postCluster(crtSeedHost)

	wantStatus(t, got, http.StatusCreated)
	e.wantSchedules(t, 1, 1)
}

func TestClusterResource_addOrUpdateErrorsGoExtra(t *testing.T) {
	e := newClusterResourceEnv(t, "127.0.0.1")

	for _, tc := range []struct {
		name   string
		got    capturedResponse
		status int
		body   string
	}{
		{"no seed", e.do("POST", "/cluster", nil), 400, `query parameter "seedHost" required`},
		{"empty seed", e.postCluster(""), 400, `query parameter "seedHost" required`},
		{"put no seed", e.do("PUT", "/cluster/x", nil), 400, `query parameter "seedHost" required`},
		{"bad query jmxPort", e.do("POST", "/cluster?seedHost=a&jmxPort=abc", nil), 404, `{"code":404,"message":"HTTP 404 Not Found"}`},
		{"bad put jmxPort", e.do("PUT", "/cluster/x?seedHost=a&jmxPort=abc", nil), 404, `{"code":404,"message":"HTTP 404 Not Found"}`},
		{"bad form jmxPort", e.postForm("POST", "/cluster/auth", url.Values{"jmxPort": {"abc"}}), 400, `{"code":400,"message":"HTTP 400 Bad Request"}`},
		{"bad put form jmxPort", e.postForm("PUT", "/cluster/auth/x", url.Values{"jmxPort": {"abc"}}), 400, `{"code":400,"message":"HTTP 400 Bad Request"}`},
		{"form without type", e.do("POST", "/cluster/auth", strings.NewReader("seedHost=a")), 415, `{"code":415,"message":"HTTP 415 Unsupported Media Type"}`},
		{"form seed in query only", e.do("POST", "/cluster/auth?seedHost=a", strings.NewReader("jmxPort="), "Content-Type", "application/x-www-form-urlencoded"), 400, `query parameter "seedHost" required`},
		{"jmx on put form", e.postForm("PUT", "/cluster/auth/x", url.Values{"seedHost": {"a"}, "jmxUsername": {"u"}, "jmxPassword": {"p"}}), 400, "Unable to store JMX Credentials without first enabling encryption in the reaper configuration"},
		{"other name", e.putCluster("other", "127.0.0.1"), 400, "POST/PUT on cluster resource other called with seedHost 127.0.0.1 belonging to different cluster testcluster"},
		{"mixed-case name", e.putCluster("TestCluster", "127.0.0.1"), 400, "POST/PUT on cluster resource TestCluster called with seedHost 127.0.0.1 belonging to different cluster testcluster"},
	} {
		if tc.got.StatusCode != tc.status || string(tc.got.Body) != tc.body || tc.got.Header.Get("Content-Type") != "application/json" {
			t.Errorf("%s: %d %q %q, want %d %q", tc.name, tc.got.StatusCode, tc.got.Header.Get("Content-Type"), tc.got.Body, tc.status, tc.body)
		}
	}
	if n := e.clusterCount(t); n != 0 {
		t.Errorf("clusters = %d, want 0", n)
	}

	// Blank credentials are ignored, as one of the two alone.
	for _, form := range []url.Values{
		{"seedHost": {"127.0.0.1"}, "jmxUsername": {" "}, "jmxPassword": {"p"}},
		{"seedHost": {"127.0.0.1"}, "jmxUsername": {"u"}},
	} {
		got := e.postForm("POST", "/cluster/auth", form)
		if got.StatusCode != 201 && got.StatusCode != 204 {
			t.Errorf("%v: %d %s", form, got.StatusCode, got.Body)
		}
	}
}

func TestClusterResource_findClusterGoExtra(t *testing.T) {
	e := newResourceServer(t)
	var probes []core.Cluster
	var endpoints [][]string
	e.facade.GetClusterNameFn = func(_ context.Context, c core.Cluster, eps []string) (string, error) {
		probes, endpoints = append(probes, c), append(endpoints, eps)
		return "Test Cluster", nil
	}
	e.setLiveNodes("10.0.0.2", "10.0.0.1")

	got := e.postCluster("10.0.0.9@hint, 10.0.0.8")
	wantStatus(t, got, http.StatusCreated)
	if loc := got.Header.Get("Location"); loc != "http://example.com/cluster/testcluster" {
		t.Errorf("Location = %q", loc)
	}
	if len(probes) != 1 || probes[0].Name != "hint" || !slices.Equal(probes[0].SeedHosts, []string{"10.0.0.9@hint, 10.0.0.8"}) {
		t.Errorf("probe = %+v", probes)
	}
	if !slices.Equal(endpoints[0], []string{"10.0.0.8", "10.0.0.9"}) {
		t.Errorf("endpoints = %q", endpoints[0])
	}
	// Dynamic seeds: the live nodes become the seeds.
	if c := e.cluster(t, "testcluster"); !slices.Equal(c.SeedHosts, []string{"10.0.0.1", "10.0.0.2"}) {
		t.Errorf("seeds = %q", c.SeedHosts)
	}
	// Java's order of the node calls.
	var order []string
	for _, m := range []string{"GetClusterName", "GetPartitioner", "GetLiveNodesEndpoints"} {
		if e.facade.CallCount(m) > 0 {
			order = append(order, m)
		}
	}
	if len(order) != 3 {
		t.Errorf("calls = %v", order)
	}

	// Without dynamic seeds the parsed seeds are kept, and an existing cluster answers 204.
	e2 := newResourceServer(t)
	e2.app.Config.EnableDynamicSeedList = false
	e2.facade.GetClusterNameFn = func(context.Context, core.Cluster, []string) (string, error) { return "c", nil }
	e2.setLiveNodes("10.0.0.1")
	wantStatus(t, e2.postCluster("10.0.0.5"), http.StatusCreated)
	if c := e2.cluster(t, "c"); !slices.Equal(c.SeedHosts, []string{"10.0.0.5"}) {
		t.Errorf("seeds = %q", c.SeedHosts)
	}
	wantStatus(t, e2.postCluster("10.0.0.6"), http.StatusNoContent)
	if c := e2.cluster(t, "c"); !slices.Equal(c.SeedHosts, []string{"10.0.0.5"}) {
		t.Errorf("seeds after = %q", c.SeedHosts)
	}
}

func TestClusterResource_findClusterFailsGoExtra(t *testing.T) {
	e := newResourceServer(t)
	// The name hint fails to parse: Java's uncaught IndexOutOfBoundsException.
	if got := e.postCluster("a, b@z"); got.StatusCode != 500 || !strings.Contains(string(got.Body), "It has been logged") {
		t.Errorf("bad hint: %d %s", got.StatusCode, got.Body)
	}
	e.facade.GetClusterNameFn = func(context.Context, core.Cluster, []string) (string, error) {
		return "", errors.New("no host")
	}
	got := e.postCluster("nosuchhost.invalid")
	if got.StatusCode != 400 || string(got.Body) != "no cluster  with seed host nosuchhost.invalid" {
		t.Errorf("POST: %d %q", got.StatusCode, got.Body)
	}
	got = e.putCluster("named", "nosuchhost.invalid")
	if got.StatusCode != 400 || string(got.Body) != "no cluster named with seed host nosuchhost.invalid" {
		t.Errorf("PUT: %d %q", got.StatusCode, got.Body)
	}
}

func TestClusterResource_updateSeedsErrorsGoExtra(t *testing.T) {
	e := newClusterResourceEnv(t, "a")
	wantStatus(t, e.postCluster("a"), http.StatusCreated)

	// No overlap between the stored cluster's live nodes and the new ones: Java's uncaught
	// IllegalArgumentException, Dropwizard's 500.
	e.facade.Stub(func(f *enginetest.FakeClusterFacade) {
		f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return []string{"a"}, nil }
		f.GetLiveNodesEndpointsFn = func(context.Context, core.Cluster, []string) ([]string, error) { return []string{"b"}, nil }
	})
	got := e.postCluster("b")
	if got.StatusCode != 500 || !strings.HasPrefix(string(got.Body), `{"code":500,"message":"There was an error processing your request. It has been logged (ID `) {
		t.Errorf("no overlap: %d %s", got.StatusCode, got.Body)
	}

	// A node error: ReaperException, 500 with its message as text.
	e.facade.Stub(func(f *enginetest.FakeClusterFacade) {
		f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return nil, errors.New("down") }
	})
	got = e.postCluster("a")
	if got.StatusCode != 500 || string(got.Body) != "failed to update cluster testcluster from new seed hosts a" {
		t.Errorf("node error: %d %q", got.StatusCode, got.Body)
	}
	if c := e.cluster(t, crtClusterName); !slices.Equal(c.SeedHosts, []string{"a"}) {
		t.Errorf("seeds = %q", c.SeedHosts)
	}
}

func TestClusterResource_autoSchedulingFailsGoExtra(t *testing.T) {
	e := newClusterResourceEnv(t, crtSeedHost)
	stubAutoScheduling(e)
	e.facade.GetKeyspacesFn = func(context.Context, core.Cluster) ([]string, error) { return nil, errors.New("down") }

	got := e.postCluster(crtSeedHost)
	if got.StatusCode != 500 || string(got.Body) != "failed to automatically schedule repairs for cluster  with seed host TestHost" {
		t.Errorf("%d %q", got.StatusCode, got.Body)
	}
	if _, err := e.app.Storage.ClusterDao().GetCluster(context.Background(), crtClusterName); errors.Is(err, storage.ErrNotFound) {
		t.Error("the cluster was not stored before scheduling, as in Java")
	}
}

func TestClusterResource_testGetNonExistingCluster(t *testing.T) {
	e := newClusterResourceEnv(t, crtSeedHost)
	got := e.do("GET", "/cluster/"+crtIDontExist, nil)
	wantStatus(t, got, http.StatusNotFound)
	if string(got.Body) != `Cluster with name "i_dont_exist" not found` || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("%q %q", got.Header.Get("Content-Type"), got.Body)
	}
}

func TestClusterResource_testGetExistingCluster(t *testing.T) {
	e := newClusterResourceEnv(t, crtSeedHost)
	e.addCluster(t, crtIDoExist, core.ClusterStateActive, crtSeedHost)
	got := e.do("GET", "/cluster/"+crtIDoExist, nil)
	wantStatus(t, got, http.StatusOK)
	// Go only: the body with nothing stored for the cluster and the mock's empty nodes status.
	want := `{"name":"i_do_exist","jmx_username":"","jmx_password_is_set":false,"seed_hosts":["TestHost"],` +
		`"repair_runs":[],"repair_schedules":[],"nodes_status":{"endpointStates":[]}}`
	if string(got.Body) != want {
		t.Errorf("body = %s\nwant   %s", got.Body, want)
	}
}

// getClusterNames is GET /cluster[?seedHost=…] decoded.
func (e *resourceEnv) getClusterNames(t *testing.T, seedHost string) []string {
	t.Helper()
	target := "/cluster"
	if seedHost != "" {
		target += "?" + url.Values{"seedHost": {seedHost}}.Encode()
	}
	got := e.do("GET", target, nil)
	wantStatus(t, got, http.StatusOK)
	var names []string
	if err := json.Unmarshal(got.Body, &names); err != nil {
		t.Fatal(err)
	}
	return names
}

func TestClusterResource_testGetClusters_all(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)
	if got := e.getClusterNames(t, ""); !slices.Equal(got, []string{crtClusterName}) {
		t.Errorf("names = %q", got)
	}
}

func TestClusterResource_testGetClusters_specified(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)
	if got := e.getClusterNames(t, crtSeedHost); !slices.Equal(got, []string{crtClusterName}) {
		t.Errorf("names = %q", got)
	}
}

func TestClusterResource_testGetClusters_only_specified_first(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)
	e.addCluster(t, "cluster2", core.ClusterStateActive, "host2")
	if got := e.getClusterNames(t, crtSeedHost); !slices.Equal(got, []string{crtClusterName}) {
		t.Errorf("names = %q", got)
	}
}

func TestClusterResource_testGetClusters_only_specified_second(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)
	e.addCluster(t, "cluster2", core.ClusterStateActive, "host2")
	if got := e.getClusterNames(t, "host2"); !slices.Equal(got, []string{"cluster2"}) {
		t.Errorf("names = %q", got)
	}
}

func TestClusterResource_testGetClusters_multiple(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)
	e.addCluster(t, "cluster2", core.ClusterStateActive, "host2")
	got := e.getClusterNames(t, "")
	if len(got) != 2 || !slices.Contains(got, crtClusterName) || !slices.Contains(got, "cluster2") {
		t.Errorf("names = %q", got)
	}
}

func TestClusterResource_testGetClusters_multiple_ordered_by_name(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)
	e.addCluster(t, "abc", core.ClusterStateActive, "host2")
	if got := e.getClusterNames(t, ""); !slices.Equal(got, []string{"abc", crtClusterName}) {
		t.Errorf("names = %q", got)
	}
}

func TestClusterResource_testGetClusters_multiple_ordered_by_state(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateUnreachable, crtSeedHost)
	e.addCluster(t, "cluster2", core.ClusterStateActive, "host2")
	if got := e.getClusterNames(t, ""); !slices.Equal(got, []string{"cluster2", crtClusterName}) {
		t.Errorf("names = %q", got)
	}
}

// Java's two fail_persisting tests rely on MemoryClusterDao's assertions (run with -ea in
// tests only). Go ports them as SQLClusterDAO.AddClusterAssertions, which production never
// calls, as in Java.
func TestClusterResource_testGetClusters_fail_persisting_unknown(t *testing.T) {
	e := newResourceServer(t)
	c, err := core.NewClusterBuilder().WithName(crtClusterName).WithSeedHosts([]string{crtSeedHost}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := e.app.Storage.ClusterDao().(*storage.SQLClusterDAO).AddClusterAssertions(context.Background(), c); err == nil {
		t.Error("an UNKNOWN cluster passed the assertions")
	}
}

func TestClusterResource_testGetClusters_fail_persisting_two_clusters_same_name(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, crtSeedHost)
	c, err := core.NewClusterBuilder().WithName(crtClusterName).WithSeedHosts([]string{"test_host_2"}).
		WithState(core.ClusterStateActive).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := e.app.Storage.ClusterDao().(*storage.SQLClusterDAO).AddClusterAssertions(context.Background(), c); err == nil {
		t.Error("a second cluster with the same name and no common seed passed the assertions")
	}
}

func TestClusterResource_getClusterListGoExtra(t *testing.T) {
	e := newResourceServer(t)
	if got := e.do("GET", "/cluster", nil); string(got.Body) != "[]" {
		t.Errorf("empty: %s", got.Body)
	}
	e.addCluster(t, "c1", core.ClusterStateActive, "10.0.0.1", "10.0.0.2")
	for seed, want := range map[string]string{
		"10.0.0.2": `["c1"]`,
		"10.0.0":   `[]`, // exact membership
		"":         `["c1"]`,
	} {
		got := e.do("GET", "/cluster?seedHost="+url.QueryEscape(seed), nil)
		if string(got.Body) != want {
			t.Errorf("seedHost=%q: %s, want %s", seed, got.Body, want)
		}
	}
}

func TestClusterResource_getClusterGoExtra(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, "127.0.0.1")
	unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, crtClusterName), "ks")
	for range 3 {
		enginetest.AddRunWithSegments(t, e.app.Storage, unit, 2)
	}

	runsOf := func(target string) int {
		t.Helper()
		got := e.do("GET", target, nil)
		wantStatus(t, got, http.StatusOK)
		var body struct {
			Name       string           `json:"name"`
			RepairRuns []map[string]any `json:"repair_runs"`
		}
		if err := json.Unmarshal(got.Body, &body); err != nil {
			t.Fatal(err)
		}
		if body.Name != crtClusterName {
			t.Errorf("name = %q", body.Name)
		}
		for _, r := range body.RepairRuns {
			if r["total_segments"] != float64(2) {
				t.Errorf("total_segments = %v", r["total_segments"])
			}
		}
		return len(body.RepairRuns)
	}
	if n := runsOf("/cluster/testcluster"); n != 3 {
		t.Errorf("runs = %d", n)
	}
	if n := runsOf("/cluster/testcluster?limit=2"); n != 2 {
		t.Errorf("limit=2: runs = %d", n)
	}
	if n := runsOf("/cluster/testcluster?limit=%2B1"); n != 1 {
		t.Errorf("limit=+1: runs = %d", n)
	}
	if n := runsOf("/cluster/testcluster?limit="); n != 3 {
		t.Errorf("limit=: runs = %d", n)
	}
	if n := runsOf("/cluster/TestCluster"); n != 3 { // symbolic name
		t.Errorf("mixed case: runs = %d", n)
	}

	got := e.do("GET", "/cluster/testcluster?limit=abc", nil)
	if got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("bad limit: %d %s", got.StatusCode, got.Body)
	}
	got = e.do("GET", "/cluster/a%5Cb%22", nil) // no Go quoting of the path value
	if got.StatusCode != 404 || string(got.Body) != `Cluster with name "a\b"" not found` {
		t.Errorf("escaped name: %d %s", got.StatusCode, got.Body)
	}
	got = e.do("GET", "/cluster/auth", nil)
	if got.StatusCode != 404 || string(got.Body) != `Cluster with name "auth" not found` {
		t.Errorf("/cluster/auth: %d %s", got.StatusCode, got.Body)
	}

	// A node error: Java's ReaperException, 500 with the message (see getCluster).
	e.facade.GetNodesStatusFn = func(context.Context, core.Cluster) (view.NodesStatus, error) {
		return view.NodesStatus{}, errors.New("node down")
	}
	got = e.do("GET", "/cluster/testcluster", nil)
	if got.StatusCode != 500 || string(got.Body) != "node down" {
		t.Errorf("node error: %d %s", got.StatusCode, got.Body)
	}
}

func TestClusterResource_getClusterTablesGoExtra(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, "127.0.0.1")
	e.facade.ListTablesByKeyspaceFn = func(_ context.Context, c core.Cluster) (map[string][]string, error) {
		if c.Name != crtClusterName {
			t.Errorf("cluster = %q", c.Name)
		}
		return map[string][]string{"ks2": {"t1"}, "ks1": {"a", "b"}}, nil
	}
	got := e.do("GET", "/cluster/TestCluster/tables", nil)
	if got.StatusCode != 200 || string(got.Body) != `{"ks1":["a","b"],"ks2":["t1"]}` {
		t.Errorf("tables: %d %s", got.StatusCode, got.Body)
	}

	internal := `{"code":500,"message":"There was an error processing your request. It has been logged (ID `
	got = e.do("GET", "/cluster/nope/tables", nil)
	if got.StatusCode != 500 || !strings.HasPrefix(string(got.Body), internal) {
		t.Errorf("unknown cluster: %d %s", got.StatusCode, got.Body)
	}
	e.facade.ListTablesByKeyspaceFn = func(context.Context, core.Cluster) (map[string][]string, error) {
		return nil, errors.New("down")
	}
	got = e.do("GET", "/cluster/testcluster/tables", nil)
	if got.StatusCode != 500 || !strings.HasPrefix(string(got.Body), internal) {
		t.Errorf("node error: %d %s", got.StatusCode, got.Body)
	}
}

func TestClusterResource_testClusterDeleting(t *testing.T) {
	e := newClusterResourceEnv(t, crtSeedHost)
	stubAutoScheduling(e)

	wantStatus(t, e.postCluster(crtSeedHost), http.StatusCreated)
	e.wantSchedules(t, 1, 1)

	wantStatus(t, e.do("DELETE", "/cluster/"+crtClusterName, nil), http.StatusConflict)
	wantStatus(t, e.do("DELETE", "/cluster/"+crtClusterName+"?force=false", nil), http.StatusConflict)
	wantStatus(t, e.do("DELETE", "/cluster/"+crtClusterName+"?force=true", nil), http.StatusAccepted)
}

// deleteFixture stores testcluster with a unit and a run, and with a schedule when withSchedule.
func deleteFixture(t *testing.T, withSchedule bool) (*resourceEnv, core.RepairRun) {
	t.Helper()
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, "127.0.0.1")
	cluster := e.cluster(t, crtClusterName)
	unit := enginetest.AddRepairUnit(t, e.app.Storage, cluster, "ks")
	run, _ := enginetest.AddRunWithSegments(t, e.app.Storage, unit, 1)
	if withSchedule {
		_, err := e.app.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(),
			core.NewRepairScheduleBuilder(unit.ID).
				WithDaysBetween(1).
				WithNextActivation(enginetest.FixedNow).
				WithRepairParallelism(core.RepairParallelismParallel).
				WithIntensity(0.5).
				WithSegmentCountPerNode(1))
		if err != nil {
			t.Fatal(err)
		}
	}
	return e, run
}

func TestClusterResource_deleteClusterGoExtra(t *testing.T) {
	e, _ := deleteFixture(t, true)
	got := e.do("DELETE", "/cluster/testcluster", nil)
	if got.StatusCode != 409 || string(got.Body) != `cluster "testcluster" cannot be deleted, as it has repair schedules` ||
		got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("schedules: %d %q %q", got.StatusCode, got.Header.Get("Content-Type"), got.Body)
	}
	got = e.do("DELETE", "/cluster/testcluster?force=maybe", nil) // Boolean.valueOf: false
	if got.StatusCode != 409 {
		t.Errorf("force=maybe: %d", got.StatusCode)
	}

	e, _ = deleteFixture(t, false)
	got = e.do("DELETE", "/cluster/testcluster", nil)
	if got.StatusCode != 409 || string(got.Body) != `cluster "testcluster" cannot be deleted, as it has repair runs` {
		t.Errorf("runs: %d %q", got.StatusCode, got.Body)
	}

	e, _ = deleteFixture(t, true)
	got = e.do("DELETE", "/cluster/testcluster?force=TRUE", nil)
	if got.StatusCode != 202 || len(got.Body) != 0 || got.Header.Get("Content-Type") != "" {
		t.Errorf("force: %d %q %q", got.StatusCode, got.Header.Get("Content-Type"), got.Body)
	}
	if n := e.clusterCount(t); n != 0 {
		t.Errorf("clusters = %d after a forced delete", n)
	}
	e.wantSchedules(t, 0, 0)
	if n := e.runCount(t, crtClusterName); n != 0 {
		t.Errorf("runs = %d after a forced delete", n)
	}

	// Unknown cluster: 202, as captured.
	got = e.do("DELETE", "/cluster/nope", nil)
	if got.StatusCode != 202 || len(got.Body) != 0 {
		t.Errorf("unknown: %d %q", got.StatusCode, got.Body)
	}

	// Mixed case: the path name goes through the symbolic name.
	e2 := newResourceServer(t)
	e2.addCluster(t, crtClusterName, core.ClusterStateActive, "127.0.0.1")
	wantStatus(t, e2.do("DELETE", "/cluster/TESTCLUSTER", nil), http.StatusAccepted)
	if n := e2.clusterCount(t); n != 0 {
		t.Errorf("clusters = %d after a mixed-case delete", n)
	}
}

// Deviation (decision 2026-12-16): Java compares the literal "clusterName" with each running
// run's cluster name, so it never refuses; Go refuses while the cluster has a RUNNING run, even
// with force.
func TestClusterResource_deleteRefusedWhileRunningGoExtra(t *testing.T) {
	e, run := deleteFixture(t, false)
	running, err := run.With().WithRunState(core.RunStateRunning).WithStartTime(enginetest.FixedNow).Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.app.Storage.RepairRunDao().UpdateRepairRun(context.Background(), running); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"/cluster/testcluster?force=true", "/cluster/TestCluster?force=true"} {
		got := e.do("DELETE", target, nil)
		name := strings.TrimSuffix(strings.TrimPrefix(target, "/cluster/"), "?force=true")
		want := `cluster "` + name + `" cannot be deleted, as it has running repairs. Stop them first.`
		if got.StatusCode != 409 || string(got.Body) != want {
			t.Errorf("%s: %d %q, want 409 %q", target, got.StatusCode, got.Body, want)
		}
	}
	if n := e.clusterCount(t); n != 1 {
		t.Errorf("clusters = %d", n)
	}
	// Another cluster's running run does not block.
	e.addCluster(t, "other", core.ClusterStateActive, "10.0.0.1")
	wantStatus(t, e.do("DELETE", "/cluster/other", nil), http.StatusAccepted)
}
