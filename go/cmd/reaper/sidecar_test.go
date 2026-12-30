package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// sidecarFile is a SIDECAR configuration on keyspace, with enforcedLocalNode unless it is "".
func sidecarFile(t *testing.T, keyspace, enforcedLocalNode string) string {
	t.Helper()
	mode := "datacenterAvailability: SIDECAR"
	if enforcedLocalNode != "" {
		mode += "\nenforcedLocalNode: " + enforcedLocalNode
	}
	return rewriteFile(t, cassandraConfigFile(t, keyspace), "datacenterAvailability: ALL", mode)
}

// A SIDECAR instance registers the cluster of its node, once, and stores that node's compactions.
//
// Java: ReaperApplication.maybeInitializeSidecarMode, selfRegisterClusterForSidecar
func TestServer_sidecarRegistersCluster(t *testing.T) {
	for name, c := range map[string]struct{ enforced, reached, localNode string }{
		"found":    {"", "127.0.0.1", "10.0.0.5"},
		"enforced": {"10.0.0.7", "10.0.0.7", "10.0.0.7"},
	} {
		t.Run(name, func(t *testing.T) {
			keyspace := cassandratest.Keyspace(t)
			file := sidecarFile(t, keyspace, c.enforced)
			start := func() *started {
				factory := enginetest.NewFakeConnectionFactory()
				factory.Fail("10.0.0.5", "10.0.0.6") // the cluster's nodes, as they know each other
				factory.Proxy(c.reached).Stub(func(p *enginetest.FakeProxy) {
					p.GetClusterNameFn = func(context.Context) string { return "Test Cluster" }
					p.GetPartitionerFn = func(context.Context) (string, error) { return "org.apache.cassandra.dht.Murmur3Partitioner", nil }
					p.GetLiveNodesFn = func(context.Context) ([]string, error) { return []string{"10.0.0.5", "10.0.0.6"}, nil }
					p.GetLocalEndpointFn = func(context.Context) (string, error) { return "10.0.0.5", nil }
				})
				return startServerDeps(t, file, nil, appDeps{factory: factory})
			}
			const registering = "registering new cluster : testcluster"
			first := start()
			waitForLog(t, first.out, "Sidecar mode. Local node is : "+c.localNode, 1)
			waitForLog(t, first.out, registering, 1)
			waitUntil(t, "the compactions of "+c.localNode, func() bool {
				var cluster, host string
				err := cassandratest.Session(t).Query("SELECT cluster, host FROM "+keyspace+".node_operations").Scan(&cluster, &host)
				return err == nil && cluster == "testcluster" && host == c.localNode
			})
			if code := first.stop(t, 10*time.Second); code != 0 {
				t.Errorf("exit code = %d, want 0", code)
			}

			second := start()
			if code, body, _ := do(t, "GET", second.app+"/cluster", nil); code != 200 || body != `["testcluster"]` {
				t.Errorf("GET /cluster = %d %s, want testcluster", code, body)
			}
			second.stop(t, 10*time.Second)
			if strings.Contains(second.out.String(), registering) {
				t.Error("a known cluster is registered again")
			}
		})
	}
}

// A node that does not answer stops the start, also when enforcedLocalNode names it. One whose
// cluster cannot be described does not: the cluster is not registered.
func TestServer_sidecarNodeFails(t *testing.T) {
	const failed = "Failed connecting to the local node in sidecar mode"
	for name, enforced := range map[string]string{"found": "", "enforced": seed} {
		for what, breakNode := range map[string]func(*enginetest.FakeConnectionFactory){
			"unreachable": func(f *enginetest.FakeConnectionFactory) { f.Fail(seed) },
			"no endpoint": func(f *enginetest.FakeConnectionFactory) {
				f.Proxy(seed).GetLocalEndpointFn = func(context.Context) (string, error) { return "", errors.New("no local endpoint") }
			},
		} {
			t.Run(name+" "+what, func(t *testing.T) {
				factory := fakeCluster()
				breakNode(factory)
				var out, errOut syncBuffer
				code := runServer(context.Background(), sidecarFile(t, cassandratest.Keyspace(t), enforced), nil, &out, &errOut, appDeps{factory: factory})
				if log := out.String(); code != 1 || !strings.Contains(log, failed) {
					t.Errorf("exit code = %d, want 1, and %q: %s", code, failed, log)
				}
			})
		}
	}
	t.Run("no partitioner", func(t *testing.T) {
		factory := fakeCluster()
		factory.Proxy(seed).GetPartitionerFn = func(context.Context) (string, error) { return "", errors.New("no partitioner") }
		s := startServerDeps(t, sidecarFile(t, cassandratest.Keyspace(t), ""), nil, appDeps{factory: factory})
		if code, body, _ := do(t, "GET", s.app+"/cluster", nil); code != 200 || body != `[]` {
			t.Errorf("GET /cluster = %d %s, want none", code, body)
		}
		waitForLog(t, s.out, "failed to find cluster with seed hosts", 1)
	})
}
