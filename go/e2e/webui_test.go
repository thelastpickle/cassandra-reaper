//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// The browser check of the web UI (webui/check.spec.js) in the pinned Playwright image on the
// compose network, against reaper (access control on) and reaper-noauth (off; compose profile
// webui, started here). Off by default, as it installs Playwright's npm package once into a
// Docker volume: E2E_PLAYWRIGHT=1 turns it on, and `-run TestWebUI` runs it without the
// scenarios. It runs last and leaves no run or schedule behind.

const (
	playwrightImage  = "mcr.microsoft.com/playwright:v1.49.1-noble@sha256:70e367e0cbf60340a5b5fd562f6247a34eb3196efab9f88a3dd56482d9fe09d2"
	playwrightVolume = "reaper-e2e-playwright"
	composeNetwork   = composeProject + "_default"
	// webuiKeyspace holds the run and the schedule the check's lists must show.
	webuiKeyspace = ksRF1
)

// seedWebUI creates, on c, a repair run and a schedule (triggering in a week) on webuiKeyspace,
// and returns the function that deletes them.
func seedWebUI(t *testing.T, c *Client) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	var r run
	must(c.Call(ctx, http.MethodPost, "/repair_run", runQuery(webuiKeyspace, nil), &r))
	must(c.Call(ctx, http.MethodPost, "/repair_schedule", url.Values{
		"clusterName": {clusterName}, "keyspace": {webuiKeyspace}, "owner": {owner},
		"scheduleDaysBetween": {"7"}, "scheduleTriggerTime": {triggerTime(time.Now().Add(7 * 24 * time.Hour))},
		"repairParallelism": {"PARALLEL"},
	}, nil))
	var all []schedule
	must(c.Call(ctx, http.MethodGet, "/repair_schedule/cluster/"+clusterName, nil, &all))
	var sched string
	for _, s := range all {
		if s.KeyspaceName == webuiKeyspace {
			sched = s.ID
		}
	}
	if sched == "" {
		t.Fatalf("no schedule on %s in %+v", webuiKeyspace, all)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, req := range []struct {
			method, path string
			q            url.Values
		}{
			{http.MethodPut, "/repair_schedule/" + sched, url.Values{"state": {"PAUSED"}}},
			{http.MethodDelete, "/repair_schedule/" + sched, url.Values{"owner": {owner}}},
			{http.MethodDelete, "/repair_run/" + r.ID, url.Values{"owner": {owner}}},
		} {
			if err := c.Call(ctx, req.method, req.path, req.q, nil); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}
}

func TestWebUI(t *testing.T) {
	if os.Getenv("E2E_PLAYWRIGHT") != "1" {
		t.Skip("E2E_PLAYWRIGHT=1 runs the browser check")
	}
	check, err := filepath.Abs("webui")
	if err != nil {
		t.Fatal(err)
	}
	docker := func(args ...string) {
		t.Helper()
		out, err := exec.Command("docker", args...).CombinedOutput()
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
			"-e", "CLUSTER="+clusterName, "-e", "LIST_TEXT="+webuiKeyspace, "-e", "VERSION=e2e", "-e", "SHOTS=/tmp/shots",
			playwrightImage, "node", "/check/check.spec.js")
	}

	t.Run("auth on", func(t *testing.T) {
		t.Cleanup(seedWebUI(t, reaper))
		runCheck("http://reaper:8080", "admin", "admin")
	})

	// Access control off: no /login, no token; the UI must never show login or send
	// Authorization. This Reaper has its own empty storage: register the cluster and seed it.
	t.Run("auth off", func(t *testing.T) {
		if _, err := compose("--profile", "webui", "up", "-d", "reaper-noauth"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = compose("--profile", "webui", "rm", "-sfv", "reaper-noauth") })
		u, err := hostURL("reaper-noauth", "8080")
		if err != nil {
			t.Fatal(err)
		}
		if err := waitHTTP(u+"/ping", http.StatusNoContent, 2*time.Minute); err != nil {
			t.Fatal(err)
		}
		noauth := NewClient(u)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := noauth.Call(ctx, http.MethodPost, "/cluster", url.Values{"seedHost": {seedHost}}, nil); err != nil {
			t.Fatal(fmt.Errorf("registering the cluster on reaper-noauth: %w", err))
		}
		t.Cleanup(seedWebUI(t, noauth))
		runCheck("http://reaper-noauth:8080", "", "")
	})
}
