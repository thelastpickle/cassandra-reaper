package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func TestReaperResource_testGetDatacenterAvailability(t *testing.T) {
	e := newResourceServer(t)
	e.app.Config.DatacenterAvailability = config.DatacenterAvailabilityEach

	got := e.do("GET", "/reaper/datacenterAvailability", nil)

	wantStatus(t, got, http.StatusOK)
	var body map[string]string
	if err := json.Unmarshal(got.Body, &body); err != nil {
		t.Fatal(err)
	}
	if body["datacenterAvailability"] != "EACH" {
		t.Errorf("body = %s", got.Body)
	}
}

func TestReaperResource_datacenterAvailabilityBytesGoExtra(t *testing.T) {
	e := newResourceServer(t)
	got := e.do("GET", "/reaper/datacenterAvailability", nil)
	if got.StatusCode != 200 || string(got.Body) != `{"datacenterAvailability":"ALL"}` || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("%d %q %s", got.StatusCode, got.Header.Get("Content-Type"), got.Body)
	}
}

func TestNodeStatsResource_listTokensGoExtra(t *testing.T) {
	e := newResourceServer(t)
	e.addCluster(t, crtClusterName, core.ClusterStateActive, "127.0.0.1")
	e.facade.GetTokensByNodeFn = func(_ context.Context, c core.Cluster) (map[string][]string, error) {
		if c.Name != crtClusterName {
			t.Errorf("cluster = %q", c.Name)
		}
		// The facade's numeric order (RGO-19), kept as is.
		return map[string][]string{"127.0.0.1": {"-5", "3", "40"}, "127.0.0.2": {}}, nil
	}

	got := e.do("GET", "/node/tokens/TestCluster/127.0.0.1", nil)
	if got.StatusCode != 200 || string(got.Body) != `["-5","3","40"]` || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("known host: %d %q %s", got.StatusCode, got.Header.Get("Content-Type"), got.Body)
	}
	got = e.do("GET", "/node/tokens/testcluster/127.0.0.2", nil)
	if got.StatusCode != 200 || string(got.Body) != `[]` {
		t.Errorf("no tokens: %d %s", got.StatusCode, got.Body)
	}

	// Unknown host: Java's null entity, 200 with no body and no Content-Type.
	got = e.do("GET", "/node/tokens/testcluster/10.9.9.9", nil)
	if got.StatusCode != 200 || len(got.Body) != 0 || got.Header.Get("Content-Type") != "" || got.Header.Get("Content-Length") != "0" {
		t.Errorf("unknown host: %d %q %q %q", got.StatusCode, got.Header.Get("Content-Type"), got.Header.Get("Content-Length"), got.Body)
	}

	// Unknown cluster: Java's NullPointerException message as text.
	got = e.do("GET", "/node/tokens/nope/127.0.0.1", nil)
	if got.StatusCode != 500 || got.Header.Get("Content-Type") != "application/json" ||
		string(got.Body) != `Cannot invoke "io.cassandrareaper.core.Cluster.getSeedHosts()" because "cluster" is null` {
		t.Errorf("unknown cluster: %d %q %s", got.StatusCode, got.Header.Get("Content-Type"), got.Body)
	}

	// A node error: 500 with the message.
	e.facade.GetTokensByNodeFn = func(context.Context, core.Cluster) (map[string][]string, error) {
		return nil, errors.New("node down")
	}
	got = e.do("GET", "/node/tokens/testcluster/127.0.0.1", nil)
	if got.StatusCode != 500 || string(got.Body) != "node down" {
		t.Errorf("node error: %d %s", got.StatusCode, got.Body)
	}
}
