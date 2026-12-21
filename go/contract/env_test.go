//go:build contract

package contract

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// The environment of the tagged contract tests: TestMain starts compose.yaml (or uses
// CONTRACT_JAVA_URL / CONTRACT_GO_URL), logs in, runs the tests and writes the report.

const composeProject = "reaper-contract"

var (
	runner *Runner
	report Report
	// cassandraMgmtURL is the node's Management API on the host ("" when reusing servers).
	cassandraMgmtURL string
)

func compose(args ...string) (string, error) {
	cmd := exec.Command("docker", append([]string{"compose", "-f", "compose.yaml", "-p", composeProject}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("docker compose %s: %w\n%s", strings.Join(args, " "), err, out)
	}
	return string(out), nil
}

func composeLogs() {
	for _, svc := range []string{"cassandra", "reaper-java", "reaper-go", "reaper-go-noauth"} {
		out, _ := compose("logs", "--no-color", "--tail", "50", svc)
		fmt.Fprintf(os.Stderr, "--- last 50 lines of %s\n%s\n", svc, out)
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

// waitFor polls url until it answers want, or fails when a container of the project stops or
// the time runs out.
func waitFor(url string, want int, limit time.Duration) error {
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(limit)
	for {
		resp, err := client.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == want {
				return nil
			}
		}
		// Any service that stopped ends the wait: a Reaper that exits must not cost the
		// 5 minutes of the Cassandra wait.
		if out, err := compose("ps", "-a", "--status", "exited", "--status", "dead", "--format", "{{.Service}}"); err == nil && strings.TrimSpace(out) != "" {
			return fmt.Errorf("service(s) stopped while waiting for %s: %s", url, strings.Join(strings.Fields(out), ", "))
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s did not answer %d within %s (last error: %v)", url, want, limit, err)
		}
		time.Sleep(2 * time.Second)
	}
}

func startCompose() (javaURL, goURL string, err error) {
	if _, err := compose("down", "-v", "--remove-orphans"); err != nil {
		return "", "", err
	}
	if _, err := compose("up", "-d"); err != nil {
		return "", "", err
	}
	if cassandraMgmtURL, err = hostURL("cassandra", "8080"); err != nil {
		return "", "", err
	}
	if javaURL, err = hostURL("reaper-java", "8080"); err != nil {
		return "", "", err
	}
	if goURL, err = hostURL("reaper-go", "8080"); err != nil {
		return "", "", err
	}
	if err := waitFor(cassandraMgmtURL+"/api/v0/probes/readiness", http.StatusOK, 5*time.Minute); err != nil {
		return "", "", err
	}
	for _, u := range []string{javaURL, goURL} {
		if err := waitFor(u+"/ping", http.StatusNoContent, 2*time.Minute); err != nil {
			return "", "", err
		}
	}
	return javaURL, goURL, nil
}

func TestMain(m *testing.M) {
	flag.Parse()
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	javaURL, goURL := os.Getenv("CONTRACT_JAVA_URL"), os.Getenv("CONTRACT_GO_URL")
	useCompose := javaURL == "" || goURL == ""
	if useCompose {
		var err error
		if os.Getenv("CONTRACT_KEEP") != "1" {
			defer func() { _, _ = compose("down", "-v", "--remove-orphans") }()
		}
		if javaURL, goURL, err = startCompose(); err != nil {
			fmt.Fprintln(os.Stderr, "contract: start-up failed:", err)
			composeLogs()
			return 1
		}
	}
	fmt.Printf("contract: java %s, go %s\n", javaURL, goURL)
	runner = NewRunner(
		Server{Name: "java", BaseURL: javaURL, User: "admin", Password: "admin"},
		Server{Name: "go", BaseURL: goURL, User: "admin", Password: "admin"})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	err := runner.Login(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "contract:", err)
		if useCompose {
			composeLogs()
		}
		return 1
	}
	code := m.Run()
	path := os.Getenv("CONTRACT_REPORT")
	if path == "" {
		path = "contract-report.json"
	}
	if err := report.WriteFile(path); err != nil {
		fmt.Fprintln(os.Stderr, "contract: writing the report:", err)
		code = 1
	}
	fmt.Printf("contract: %d cases, %d failed, report in %s\n", len(report.Cases), report.Failed(), path)
	if code != 0 && useCompose {
		composeLogs()
	}
	return code
}

// runCases runs cs in order, one subtest each, and records them in the report.
func runCases(t *testing.T, cs []Case) {
	t.Helper()
	for _, c := range cs {
		t.Run(c.Name, func(t *testing.T) {
			res := runner.Run(context.Background(), c)
			report.Add(res)
			if res.Result == ResultFail {
				t.Error(res.String())
			} else {
				t.Log(res.String())
			}
		})
	}
}
