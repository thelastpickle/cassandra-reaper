//go:build e2e

package e2e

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
)

// The environment of the e2e scenarios: TestMain starts compose.yaml (three Cassandra nodes and
// the Go Reaper), waits for the ring and Reaper, creates the schema and data, registers the
// cluster, runs the scenarios in file order and takes the stack down.

const (
	composeProject = "reaper-e2e"
	// clusterName is the image's "Test Cluster" under Reaper's symbolic name.
	clusterName = "testcluster"
	seedHost    = "cassandra-1"
	owner       = "e2e"
)

var nodes = []string{"cassandra-1", "cassandra-2", "cassandra-3"}

var (
	reaper   *Client
	adminURL string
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
	for _, svc := range append(append([]string{}, nodes...), "reaper") {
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
	return Poll(context.Background(), url+" to answer "+fmt.Sprint(want), 2*time.Second, limit, func() (bool, error) {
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
func upNodes(svc string) (int, string, error) {
	out, err := compose("exec", "-T", svc, "nodetool", "status")
	if err != nil {
		return 0, out, err
	}
	return len(regexp.MustCompile(`(?m)^UN `).FindAllString(out, -1)), out, nil
}

// waitRing waits until every node sees all three nodes UN.
func waitRing(limit time.Duration) error {
	return Poll(context.Background(), "three nodes UN", 3*time.Second, limit, func() (bool, error) {
		for _, n := range nodes {
			if up, _, err := upNodes(n); err != nil || up != len(nodes) {
				if s := stoppedServices(); s != "" {
					return false, fmt.Errorf("service(s) stopped: %s", s)
				}
				return false, nil
			}
		}
		return true, nil
	})
}

// startCompose starts the stack from scratch, or with E2E_REUSE=1 keeps running Cassandra nodes
// and recreates only Reaper, with fresh storage.
func startCompose() error {
	if os.Getenv("E2E_REUSE") == "1" {
		if _, err := compose("rm", "-sfv", "reaper"); err != nil {
			return err
		}
		_, _ = exec.Command("docker", "volume", "rm", "-f", composeProject+"_reaper-storage").CombinedOutput()
	} else if _, err := compose("down", "-v", "--remove-orphans"); err != nil {
		return err
	}
	// up returns once the nodes have bootstrapped one after the other (depends_on healthy).
	if _, err := compose("up", "-d"); err != nil {
		return err
	}
	for _, n := range nodes {
		u, err := hostURL(n, "8080")
		if err != nil {
			return err
		}
		if err := waitHTTP(u+"/api/v0/probes/readiness", http.StatusOK, 5*time.Minute); err != nil {
			return err
		}
	}
	return waitRing(5 * time.Minute)
}

// startReaper waits for Reaper's /ping and logs in.
func startReaper() error {
	appURL, err := hostURL("reaper", "8080")
	if err != nil {
		return err
	}
	if adminURL, err = hostURL("reaper", "8081"); err != nil {
		return err
	}
	if err := waitHTTP(appURL+"/ping", http.StatusNoContent, 2*time.Minute); err != nil {
		return err
	}
	reaper = NewClient(appURL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return reaper.Login(ctx, "admin", "admin")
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
		{"reaper", startReaper},
		{"cluster", registerCluster},
	}
	for _, s := range steps {
		if err := s.fn(); err != nil {
			fmt.Fprintf(os.Stderr, "e2e: %s: %v\n", s.name, err)
			composeLogs("100")
			return 1
		}
		fmt.Printf("e2e: %s ready after %s\n", s.name, time.Since(start).Round(time.Second))
	}
	code := m.Run()
	if code != 0 {
		composeLogs("200")
	}
	return code
}

// registerCluster adds the cluster through its first node, as the operator does.
func registerCluster() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	return reaper.Call(ctx, http.MethodPost, "/cluster", map[string][]string{"seedHost": {seedHost}}, nil)
}
