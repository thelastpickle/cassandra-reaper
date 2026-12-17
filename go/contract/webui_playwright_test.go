//go:build contract

package contract

import (
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// The browser smoke test of the web UI on Go Reaper (RGO-47, optional): go/e2e/webui/check.spec.js
// in the pinned Playwright image, on the compose network, against reaper-go. Off by default (it
// downloads Playwright's npm package once into a Docker volume); CONTRACT_PLAYWRIGHT=1 turns it
// on. The file sorts after the suite_* files; it leaves no cluster, run or schedule.

const (
	playwrightImage  = "mcr.microsoft.com/playwright:v1.49.1-noble@sha256:70e367e0cbf60340a5b5fd562f6247a34eb3196efab9f88a3dd56482d9fe09d2"
	playwrightVolume = "reaper-contract-playwright"
	composeNetwork   = "reaper-contract_default"
)

func TestWebUIPlaywright(t *testing.T) {
	if os.Getenv("CONTRACT_PLAYWRIGHT") != "1" {
		t.Skip("CONTRACT_PLAYWRIGHT=1 runs the browser check")
	}
	if cassandraMgmtURL == "" {
		t.Skip("external servers: the browser check needs the compose network")
	}
	ensureSchema(t)
	t.Cleanup(func() { cleanupClientGo(t) })

	// What the check looks at: the cluster, a run and a schedule (keyspaces contract_*).
	goOnly(t,
		Request{Method: http.MethodPost, Path: "/cluster/auth", Form: url.Values{"seedHost": {seedHost}}},
		Request{Method: http.MethodPost, Path: "/repair_run", Query: repairFormQuery(testKeyspace, "t1")},
		Request{Method: http.MethodPost, Path: "/repair_schedule", Query: scheduleFormQuery()},
	)

	check, err := filepath.Abs("../e2e/webui")
	if err != nil {
		t.Fatal(err)
	}
	docker := func(args ...string) {
		t.Helper()
		cmd := exec.Command("docker", args...)
		out, err := cmd.CombinedOutput()
		t.Logf("docker %s:\n%s", args[0], out)
		if err != nil {
			t.Fatalf("docker %v: %v", args, err)
		}
	}
	docker("run", "--rm", "-v", playwrightVolume+":/work", "-w", "/work", playwrightImage,
		"sh", "-c", "test -d node_modules/playwright || (npm init -y >/dev/null && npm i playwright@1.49.1)")
	docker("run", "--rm", "--network", composeNetwork,
		"-v", playwrightVolume+":/work", "-v", check+":/check:ro", "-e", "NODE_PATH=/work/node_modules",
		"-e", "MODE=go", "-e", "BASE_URL=http://reaper-go:8080", "-e", "USERNAME=admin", "-e", "PASSWORD=admin",
		"-e", "CLUSTER="+clusterName, "-e", "LIST_TEXT=contract_", "-e", "SHOTS=/tmp/shots",
		playwrightImage, "node", "/check/check.spec.js")
}
