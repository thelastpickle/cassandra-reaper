//go:build e2e

package tlse2e

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/e2e"
)

// The environment of the TLS scenarios: TestMain starts compose.yaml (two Cassandra nodes whose
// Management API requires mutual TLS, and four Go Reapers), waits for the ring, creates the
// schema and data, waits for every Reaper and logs in, runs the scenarios in source order and
// takes the stack down. Clusters are registered by the scenarios.

const (
	composeProject = "reaper-e2e-tls"
	// clusterName is the image's "Test Cluster" under Reaper's symbolic name.
	clusterName = "testcluster"
	owner       = "e2e-tls"
	ksGlobal    = "e2e_tls_global"
	ksDir       = "e2e_tls_dir"
	baseRows    = 2000
)

var (
	nodes          = []string{"cassandra-1", "cassandra-2"}
	reaperServices = []string{"reaper-global", "reaper-dir", "reaper-badclient", "reaper-badserver"}
	// reapers are the logged-in clients, by service.
	reapers = map[string]*e2e.Client{}
)

func compose(args ...string) (string, error) {
	return composeIn(nil, args...)
}

// composeIn runs docker compose with stdin (nil: none).
func composeIn(stdin *strings.Reader, args ...string) (string, error) {
	cmd := exec.Command("docker", append([]string{"compose", "-f", "compose.yaml", "-p", composeProject}, args...)...)
	if stdin != nil {
		cmd.Stdin = stdin
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("docker compose %s: %w\n%s", strings.Join(args, " "), err, out)
	}
	return string(out), nil
}

func composeLogs(tail string) {
	for _, svc := range append(append([]string{}, nodes...), reaperServices...) {
		out, _ := compose("logs", "--no-color", "--tail", tail, svc)
		fmt.Fprintf(os.Stderr, "--- last %s lines of %s\n%s\n", tail, svc, out)
	}
}

// hostURL is http://<published address> of a service's container port.
func hostURL(svc, port string) (string, error) {
	out, err := compose("port", svc, port)
	if err != nil {
		return "", err
	}
	addr := strings.TrimSpace(out)
	if addr == "" || strings.HasSuffix(addr, ":0") {
		return "", fmt.Errorf("%s:%s is not published", svc, port)
	}
	return "http://" + addr, nil
}

// stoppedServices names the services whose container exited or died.
func stoppedServices() string {
	out, err := compose("ps", "-a", "--status", "exited", "--status", "dead", "--format", "{{.Service}}")
	if err != nil {
		return ""
	}
	return strings.Join(strings.Fields(out), ", ")
}

// waitHTTP polls url until it answers want; a stopped container ends the wait at once.
func waitHTTP(url string, want int, limit time.Duration) error {
	client := &http.Client{Timeout: 5 * time.Second}
	return e2e.Poll(context.Background(), url+" to answer "+fmt.Sprint(want), 2*time.Second, limit, func() (bool, error) {
		resp, err := client.Get(url)
		if err == nil {
			resp.Body.Close() //nolint:errcheck // response body, not read
			if resp.StatusCode == want {
				return true, nil
			}
		}
		if s := stoppedServices(); s != "" {
			return false, fmt.Errorf("service(s) stopped: %s", s)
		}
		return false, nil
	})
}

// upNodes counts the nodes nodetool status on svc shows Up/Normal.
func upNodes(svc string) (int, error) {
	out, err := compose("exec", "-T", svc, "nodetool", "status")
	if err != nil {
		return 0, err
	}
	return len(regexp.MustCompile(`(?m)^UN `).FindAllString(out, -1)), nil
}

// startCompose starts the stack from scratch and waits until every node sees both nodes UN. The
// Management API's readiness probe is not used: it would need a client certificate.
func startCompose() error {
	if _, err := compose("down", "-v", "--remove-orphans"); err != nil {
		return err
	}
	// up returns once the nodes have bootstrapped one after the other (depends_on healthy).
	if _, err := compose("up", "-d"); err != nil {
		return err
	}
	return e2e.Poll(context.Background(), "two nodes UN", 3*time.Second, 5*time.Minute, func() (bool, error) {
		for _, n := range nodes {
			if up, err := upNodes(n); err != nil || up != len(nodes) {
				if s := stoppedServices(); s != "" {
					return false, fmt.Errorf("service(s) stopped: %s", s)
				}
				return false, nil
			}
		}
		return true, nil
	})
}

func schemaCQL() string {
	var b strings.Builder
	for _, ks := range []string{ksGlobal, ksDir} {
		fmt.Fprintf(&b, "CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2};\n", ks)
		for _, t := range []string{"t1", "t2"} {
			fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s.%s (id int PRIMARY KEY, v text);\n", ks, t)
		}
	}
	return b.String()
}

// cql runs statements with cqlsh on cassandra-1.
func cql(stmts string) (string, error) {
	return composeIn(strings.NewReader(stmts), "exec", "-T", "cassandra-1", "cqlsh")
}

// loadData creates the two keyspaces, writes baseRows rows to each table (cqlsh COPY FROM a CSV
// on cassandra-1) and flushes both nodes.
func loadData() error {
	var err error
	for try := 0; try < 30; try++ { // CQL may accept clients a little after the ring is up
		if _, err = cql(schemaCQL()); err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return fmt.Errorf("creating the schema: %w", err)
	}
	var csv strings.Builder
	for i := 0; i < baseRows; i++ {
		fmt.Fprintf(&csv, "%d,value-%d-%s\n", i, i, strings.Repeat("x", 64))
	}
	if _, err := composeIn(strings.NewReader(csv.String()), "exec", "-T", "cassandra-1", "sh", "-c", "cat > /tmp/e2e_tls.csv"); err != nil {
		return err
	}
	var cp strings.Builder
	for _, ks := range []string{ksGlobal, ksDir} {
		for _, t := range []string{"t1", "t2"} {
			fmt.Fprintf(&cp, "COPY %s.%s (id, v) FROM '/tmp/e2e_tls.csv';\n", ks, t)
		}
	}
	if _, err := cql(cp.String()); err != nil {
		return fmt.Errorf("writing the rows: %w", err)
	}
	for _, n := range nodes {
		if _, err := compose("exec", "-T", n, "nodetool", "flush"); err != nil {
			return err
		}
	}
	return nil
}

// startReapers waits for every Reaper's /ping and logs in.
func startReapers() error {
	for _, svc := range reaperServices {
		u, err := hostURL(svc, "8080")
		if err != nil {
			return err
		}
		if err := waitHTTP(u+"/ping", http.StatusNoContent, 2*time.Minute); err != nil {
			return err
		}
		c := e2e.NewClient(u)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		err = c.Login(ctx, "admin", "admin")
		cancel()
		if err != nil {
			return fmt.Errorf("%s: %w", svc, err)
		}
		reapers[svc] = c
	}
	return nil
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
	steps := []struct {
		name string
		fn   func() error
	}{
		{"compose", startCompose},
		{"schema and data", loadData},
		{"reapers", startReapers},
	}
	for _, s := range steps {
		if err := s.fn(); err != nil {
			fmt.Fprintf(os.Stderr, "e2e-tls: %s: %v\n", s.name, err)
			composeLogs("100")
			return 1
		}
		fmt.Printf("e2e-tls: %s ready after %s\n", s.name, time.Since(start).Round(time.Second))
	}
	code := m.Run()
	if code != 0 {
		composeLogs("200")
	}
	return code
}
