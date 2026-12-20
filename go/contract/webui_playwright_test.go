//go:build contract

package contract

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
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
	seed := []Request{
		{Method: http.MethodPost, Path: "/cluster/auth", Form: url.Values{"seedHost": {seedHost}}},
		{Method: http.MethodPost, Path: "/repair_run", Query: repairFormQuery(testKeyspace, "t1")},
		{Method: http.MethodPost, Path: "/repair_schedule", Query: scheduleFormQuery()},
	}
	goOnly(t, seed...)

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
	runCheck := func(base, user, password string) {
		t.Helper()
		docker("run", "--rm", "--network", composeNetwork,
			"-v", playwrightVolume+":/work", "-v", check+":/check:ro", "-e", "NODE_PATH=/work/node_modules",
			"-e", "BASE_URL="+base, "-e", "USERNAME="+user, "-e", "PASSWORD="+password,
			"-e", "CLUSTER="+clusterName, "-e", "LIST_TEXT=contract_", "-e", "SHOTS=/tmp/shots",
			playwrightImage, "node", "/check/check.spec.js")
	}
	t.Run("auth on", func(t *testing.T) { runCheck("http://reaper-go:8080", "admin", "admin") })

	// Access control off: no /login, no token; the UI must never show login or send Authorization.
	// The second Reaper has its own (empty) storage, so it gets the same cluster, run and schedule.
	t.Run("auth off", func(t *testing.T) {
		noauthURL, err := hostURL("reaper-go-noauth", "8080")
		if err != nil {
			t.Fatal(err)
		}
		if err := waitFor(noauthURL+"/ping", http.StatusNoContent, 2*time.Minute); err != nil {
			t.Fatal(err)
		}
		noauth := Server{Name: "go-noauth", BaseURL: noauthURL}
		t.Cleanup(func() { cleanupClientGo(t, noauth) })
		for _, req := range seed {
			resp, err := runner.sendUntil(context.Background(), noauth, req)
			if err != nil {
				t.Fatalf("seeding go-noauth: %v", err)
			}
			if resp.status >= 400 {
				t.Fatalf("seeding go-noauth: %s: status %d: %s", describe(req), resp.status, resp.body)
			}
		}
		runCheck("http://reaper-go-noauth:8080", "", "")
	})
}
