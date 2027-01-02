//go:build e2e

// Package multi holds the end-to-end tests of several Reapers on Cassandra storage: see README.md.
package multi

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/e2e"
)

// The environment: TestMain starts the four Cassandra nodes of compose.yaml and writes the data.
// Each test then starts the Reapers of one mode on an empty Reaper keyspace (startMode).

const (
	composeProject = "reaper-e2e-multi"
	// clusterName is "Test Cluster" under Reaper's symbolic name.
	clusterName    = "testcluster"
	owner          = "e2e"
	reaperKeyspace = "reaper_db"
)

// nodes are the Cassandra services; the first two are in dc1, the others in dc2.
var nodes = []string{"cassandra-1", "cassandra-2", "cassandra-3", "cassandra-4"}

var (
	session *gocql.Session    // to cassandra-1
	nodeIP  map[string]string // the address of each of nodes, as Reaper sees it
)

// instance is one Reaper.
type instance struct {
	service string
	network string // the service whose network it is in, which publishes its ports
	app     string // its ports in that network
	admin   string
	client  *e2e.Client
	// adminURL is where the last start published the admin port.
	adminURL string
}

// mode is a datacenterAvailability with its Reapers.
type mode struct {
	name      string
	instances []*instance
	expected  []*regexp.Regexp // errors that are normal in this mode
}

func compose(args ...string) (string, error) {
	cmd := exec.Command("docker", append([]string{
		"compose", "-f", "compose.yaml", "-p", composeProject,
		"--profile", "all", "--profile", "local", "--profile", "each", "--profile", "sidecar",
	}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("docker compose %s: %w\n%s", strings.Join(args, " "), err, out)
	}
	return string(out), nil
}

func composeLogs(tail string, services ...string) {
	for _, svc := range services {
		out, _ := compose("logs", "--no-color", "--tail", tail, svc)
		fmt.Fprintf(os.Stderr, "--- last %s lines of %s\n%s\n", tail, svc, out)
	}
}

// hostAddr is the published address of a service's container port.
func hostAddr(svc, port string) (string, error) {
	out, err := compose("port", svc, port)
	if err != nil {
		return "", err
	}
	addr := strings.TrimSpace(out)
	if addr == "" || strings.HasSuffix(addr, ":0") {
		return "", fmt.Errorf("%s:%s is not published", svc, port)
	}
	return addr, nil
}

// waitHTTP polls url until it answers want.
func waitHTTP(url string, want int, limit time.Duration) error {
	client := &http.Client{Timeout: 5 * time.Second}
	return e2e.Poll(context.Background(), url+" to answer "+strconv.Itoa(want), time.Second, limit, func() (bool, error) {
		resp, err := client.Get(url)
		if err != nil {
			return false, nil //nolint:nilerr // not up yet: ask again
		}
		resp.Body.Close() //nolint:errcheck // response body, not read
		return resp.StatusCode == want, nil
	})
}

// containerIP is the address of a service's container on the compose network.
func containerIP(svc string) (string, error) {
	id, err := compose("ps", "-q", svc)
	if err != nil {
		return "", err
	}
	out, err := exec.Command("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", strings.TrimSpace(id)).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("the address of %s: %w\n%s", svc, err, out)
	}
	ip := strings.TrimSpace(string(out))
	if ip == "" {
		return "", fmt.Errorf("%s has no address", svc)
	}
	return ip, nil
}

func nodetool(node string, args ...string) (string, error) {
	return compose(append([]string{"exec", "-T", node, "nodetool"}, args...)...)
}

// startCassandra starts the nodes from scratch, or with E2E_REUSE=1 keeps those that run.
func startCassandra() error {
	if os.Getenv("E2E_REUSE") != "1" {
		if _, err := compose("down", "-v", "--remove-orphans"); err != nil {
			return err
		}
	}
	// up returns once the nodes have bootstrapped one after the other (depends_on healthy).
	if _, err := compose("up", "-d", "--wait", nodes[len(nodes)-1]); err != nil {
		return err
	}
	nodeIP = map[string]string{}
	for _, n := range nodes {
		addr, err := hostAddr(n, "8080")
		if err != nil {
			return err
		}
		if err := waitHTTP("http://"+addr+"/api/v0/probes/readiness", http.StatusOK, 5*time.Minute); err != nil {
			return err
		}
		if nodeIP[n], err = containerIP(n); err != nil {
			return err
		}
	}
	return waitRing(5 * time.Minute)
}

// waitRing waits until every node sees all of them up.
func waitRing(limit time.Duration) error {
	up := regexp.MustCompile(`(?m)^UN `)
	return e2e.Poll(context.Background(), "all nodes UN", 3*time.Second, limit, func() (bool, error) {
		for _, n := range nodes {
			if out, err := nodetool(n, "status"); err != nil || len(up.FindAllString(out, -1)) != len(nodes) {
				return false, nil //nolint:nilerr // not up yet: ask again
			}
		}
		return true, nil
	})
}

// connect opens session to cassandra-1 through its published port. The other nodes' addresses are
// not reachable from the host.
func connect() error {
	addr, err := hostAddr(nodes[0], "9042")
	if err != nil {
		return err
	}
	host, port, _ := strings.Cut(addr, ":")
	cluster := gocql.NewCluster(host)
	if cluster.Port, err = strconv.Atoi(port); err != nil {
		return err
	}
	cluster.DisableInitialHostLookup = true
	cluster.Consistency = gocql.One // ksDC2 has no replica in the DC of cassandra-1
	cluster.Timeout, cluster.ConnectTimeout = 30*time.Second, 30*time.Second
	session, err = cluster.CreateSession()
	return err
}

func TestMain(m *testing.M) {
	flag.Parse()
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	if os.Getenv("E2E_KEEP") != "1" {
		defer func() { _, _ = compose("down", "-v", "--remove-orphans") }()
	}
	start := time.Now()
	for _, s := range []struct {
		name string
		fn   func() error
	}{{"cassandra", startCassandra}, {"session", connect}, {"schema and data", loadData}} {
		if err := s.fn(); err != nil {
			fmt.Fprintf(os.Stderr, "e2e: %s: %v\n", s.name, err)
			composeLogs("100", nodes...)
			return 1
		}
		fmt.Printf("e2e: %s ready after %s\n", s.name, time.Since(start).Round(time.Second))
	}
	defer session.Close()
	return m.Run()
}

// services lists what runs of the mode: its Reapers and their networks, but not the Cassandra nodes.
func (m mode) services() []string {
	var out []string
	for _, i := range m.instances {
		out = append(out, i.service)
		if i.network != i.service && !slices.Contains(nodes, i.network) {
			out = append(out, i.network)
		}
	}
	return out
}

// expected are the errors that the scenarios provoke, or that are normal with several instances.
var expected = []*regexp.Regexp{
	// Two instances chose the same segment, and the other one got its locks. As in Java.
	regexp.MustCompile(`handleResult called with a segment state \((STARTED|RUNNING)\) that it should not have`),
	// "schedule states" asks for states that do not exist or cannot be set.
	regexp.MustCompile(`no enum constant ScheduleState\.UNKNOWN|Transition \w+->DELETED not supported`),
	// An instance is stopped in the middle of a request.
	regexp.MustCompile(`context canceled`),
	// Runs are aborted and deleted while a segment is being repaired.
	regexp.MustCompile(`received (START|SUCCESS|COMPLETE) on unstarted segment`),
	regexp.MustCompile(`Failed to (read|postpone) segment \S+ *\n\s*No value present`),
	regexp.MustCompile(`segment \S+ of repair run \S+: no repair unit`),
	// Cassandra, under load, could not tell whether a lock was renewed. The runner keeps its locks and
	// tries again; only when that goes on until they end is the repair cancelled and the segment postponed.
	regexp.MustCompile(`the nodes of segment \S+ of repair run \S+: CAS operation result is unknown`),
}

var heartError = regexp.MustCompile(`Couldn't extract metrics for node (\S+) in cluster`)

// unreachable are the errors of an instance that does not reach every node.
var unreachable = []*regexp.Regexp{
	// The heart tries such a node when it starts, and then every percentRepairedCheckIntervalMinutes.
	// checkLog limits their number.
	regexp.MustCompile(`Couldn't extract metrics for node \S+ in cluster \S+ *\n\s*no host could be reached`),
	// The instance chose a segment that only the other DC's instance can repair, and tries again.
	regexp.MustCompile(`RepairRun FAILURE, scheduling retry[^\n]*\n\s*no host could be reached`),
}

// startMode starts the Reapers of m, all at once, on an empty keyspace, and stops them at the end of
// the test, which fails if one of them logged an error that is not expected.
func startMode(t *testing.T, m mode) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			composeLogs("150", m.services()...)
		}
		for _, i := range m.instances {
			checkLog(t, i.service, m.expected)
		}
		if _, err := compose(append([]string{"rm", "-sfv"}, m.services()...)...); err != nil {
			t.Error(err)
		}
	})
	if _, err := compose(append([]string{"rm", "-sfv"}, m.services()...)...); err != nil {
		t.Fatal(err)
	}
	mustExec(t, "DROP KEYSPACE IF EXISTS "+reaperKeyspace)
	mustExec(t, "CREATE KEYSPACE "+reaperKeyspace+" WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 2}")
	services := make([]string, len(m.instances))
	for n, i := range m.instances {
		services[n] = i.service
	}
	if _, err := compose(append([]string{"up", "-d"}, services...)...); err != nil {
		t.Fatal(err)
	}
	for _, i := range m.instances {
		i.await(t)
	}
}

// await waits until the instance serves requests, at the ports it has now.
func (i *instance) await(t *testing.T) {
	t.Helper()
	app, err := hostAddr(i.network, i.app)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := hostAddr(i.network, i.admin)
	if err != nil {
		t.Fatal(err)
	}
	if err := waitHTTP("http://"+app+"/ping", http.StatusNoContent, 3*time.Minute); err != nil {
		t.Fatalf("%s: %v", i.service, err)
	}
	i.client, i.adminURL = e2e.NewClient("http://"+app), "http://"+admin
}

// restart stops the instance as an operator does, and starts it again.
func (i *instance) restart(t *testing.T) {
	t.Helper()
	if _, err := compose("restart", i.service); err != nil {
		t.Fatal(err)
	}
	i.await(t)
}

// kill ends the instance without a chance to give up its locks.
func (i *instance) kill(t *testing.T) {
	t.Helper()
	if _, err := compose("kill", "-s", "KILL", i.service); err != nil {
		t.Fatal(err)
	}
}

// checkLog fails the test on unexpected errors in the service's log, and keeps the log in the
// directory E2E_LOGS, if set: the container goes away.
func checkLog(t *testing.T, service string, ofMode []*regexp.Regexp) {
	t.Helper()
	logs, err := compose("logs", "--no-color", "--no-log-prefix", service)
	if err != nil {
		t.Errorf("reading the log of %s: %v", service, err)
		return
	}
	if dir := os.Getenv("E2E_LOGS"); dir != "" {
		if err := os.WriteFile(filepath.Join(dir, service+".log"), []byte(logs), 0o600); err != nil {
			t.Error(err)
		}
	}
	starts := strings.Count(logs, "Reaper is ready to get things done!")
	perNode := map[string]int{}
	for _, m := range heartError.FindAllStringSubmatch(logs, -1) {
		perNode[m[1]]++
	}
	for node, n := range perNode {
		if n > 2*starts {
			t.Errorf("%s: %d heart errors for node %s in %d starts, want at most 2 for each start", service, n, node, starts)
		}
	}
	t.Logf("%s: heart errors by node: %v, in %d starts", service, perNode, starts)
	if bad := e2e.UnexpectedErrors(logs, time.Time{}, slices.Concat(expected, ofMode)); len(bad) > 0 {
		t.Errorf("unexpected errors in the log of %s:\n%s", service, strings.Join(bad, "\n"))
	}
}

func mustExec(t *testing.T, stmt string, args ...any) {
	t.Helper()
	if err := session.Query(stmt, args...).Exec(); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}
