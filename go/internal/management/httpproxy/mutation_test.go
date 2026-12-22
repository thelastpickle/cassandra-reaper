package httpproxy

// Tests that pin the boundaries and branches the mutation run (make mutation) showed unguarded.

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/mgmtapi"
)

func TestRunTask_noPanicLogsNothing(t *testing.T) {
	buf := captureLogs(t)
	ran := false
	runTask(func() { ran = true })
	if !ran {
		t.Error("task did not run")
	}
	if strings.Contains(buf.String(), "panicked") {
		t.Errorf("a task that did not panic logged: %s", buf.String())
	}
	runTask(func() { panic("boom") })
	if !strings.Contains(buf.String(), "Repair status task panicked") {
		t.Errorf("a panic was not logged: %s", buf.String())
	}
}

func TestNewHTTPClient_timeouts(t *testing.T) {
	tr, ok := newHTTPClient(nil).Transport.(*http.Transport)
	if !ok {
		t.Fatal("transport is not an *http.Transport")
	}
	if tr.TLSHandshakeTimeout != 10*time.Second || tr.ResponseHeaderTimeout != 10*time.Second {
		t.Errorf("handshake %v, response header %v; want 10s each", tr.TLSHandshakeTimeout, tr.ResponseHeaderTimeout)
	}
	if tr.IdleConnTimeout != 5*time.Minute {
		t.Errorf("idle timeout = %v, want 5m", tr.IdleConnTimeout)
	}
}

// The datacenter is recorded while the counter is positive after the increment: a counter at -1
// is 0 after a success, and is not positive.
func TestConnectAny_counterAtZeroRecordsNoDatacenter(t *testing.T) {
	f := NewFactory(t.Context(), config.HTTPManagement{}, newFactoryRegistry())
	f.counters.DecrementSuccessfulConnections("a")
	f.connect = func(context.Context, core.Node) (management.CassandraManagementProxy, error) {
		return &fakeConn{host: "a", dc: "dc-a"}, nil
	}
	if _, err := f.ConnectAny(t.Context(), nodes("a")); err != nil {
		t.Fatal(err)
	}
	if c := f.counters.GetSuccessfulConnections("a"); c != 0 {
		t.Fatalf("counter = %d, want 0", c)
	}
	if dcs := f.GetAccessibleDatacenters(); len(dcs) != 0 {
		t.Errorf("datacenters = %v, want none", dcs)
	}
}

func TestNewFactory_watcherOnlyWhenStoreConfigured(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "afile")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		cfg  config.HTTPManagement
		want bool
	}{
		{"nothing configured", config.HTTPManagement{}, false},
		{"truststores dir that exists", config.HTTPManagement{TruststoresDir: dir}, true},
		{"truststores dir that does not exist", config.HTTPManagement{TruststoresDir: filepath.Join(dir, "missing")}, false},
		{"truststores dir that is a file", config.HTTPManagement{TruststoresDir: file}, false},
		{"keystore only", config.HTTPManagement{Keystore: file}, true},
		{"truststore only", config.HTTPManagement{Truststore: file}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFactory(t.Context(), tc.cfg, newFactoryRegistry())
			if got := f.watcher != nil; got != tc.want {
				t.Errorf("watcher set = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNewFactory_gaugeRegistrationFailureIsLogged(t *testing.T) {
	buf := captureLogs(t)
	NewFactory(t.Context(), config.HTTPManagement{}, newFactoryRegistry())
	if strings.Contains(buf.String(), "Cannot create openHttpManagementConnections") {
		t.Errorf("a successful registration logged: %s", buf.String())
	}
	reg := newFactoryRegistry()
	if err := reg.Gauge(gaugeName, func() float64 { return 0 }); err != nil {
		t.Fatal(err)
	}
	NewFactory(t.Context(), config.HTTPManagement{}, reg)
	if !strings.Contains(buf.String(), "Cannot create openHttpManagementConnections") {
		t.Errorf("a failed registration was not logged: %s", buf.String())
	}
}

func TestToJSON(t *testing.T) {
	if got := toJSON(map[string]string{"a": "b"}); got != `{"a":"b"}` {
		t.Errorf("toJSON(map) = %s", got)
	}
	// A channel cannot be marshalled: the value's default formatting is the fallback.
	ch := make(chan int)
	if got := toJSON(ch); got == "" || strings.HasPrefix(got, "{") {
		t.Errorf("toJSON(chan) = %q, want the fmt.Sprint form", got)
	}
}

func TestCancelAllRepairs_logsOnlyAFailure(t *testing.T) {
	buf := captureLogs(t)
	f := newFakeAPI(t)
	f.routes[reqDeleteRep] = response{status: http.StatusAccepted}
	New("localhost", f.client(), nil).CancelAllRepairs(ctx)
	if strings.Contains(buf.String(), "Failed to cancel all repairs") {
		t.Errorf("a successful cancel logged: %s", buf.String())
	}
	f.fail(reqDeleteRep)
	New("localhost", f.client(), nil).CancelAllRepairs(ctx)
	if !strings.Contains(buf.String(), "Failed to cancel all repairs") {
		t.Errorf("a failed cancel was not logged: %s", buf.String())
	}
}

func TestJavaSplitComma_onlyCommas(t *testing.T) {
	for in, want := range map[string][]string{
		",":   {},
		",,,": {},
		"a,,": {"a"},
		"":    {""},
		"a,b": {"a", "b"},
		",a":  {"", "a"},
	} {
		if got := javaSplitComma(in); !slices.Equal(got, want) {
			t.Errorf("javaSplitComma(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseRepairNumber_prefixOnly(t *testing.T) {
	_, err := parseRepairNumber("repair-")
	if err == nil || err.Error() != `malformed repair id "repair-": strconv.ParseInt: parsing "": invalid syntax` {
		t.Errorf("err = %v, want the ParseInt error wrapped", err)
	}
	if _, err := parseRepairNumber("short"); err == nil || err.Error() != `malformed repair id "short"` {
		t.Errorf("err = %v, want the length error", err)
	}
	if n, err := parseRepairNumber("repair-7"); err != nil || n != 7 {
		t.Errorf("parseRepairNumber(repair-7) = %d, %v", n, err)
	}
}

func TestResolveHostAddress_unbalancedBracket(t *testing.T) {
	// "[::1" has no closing bracket: it is a host name, not an IPv6 literal.
	if got, err := resolveHostAddress(context.Background(), "[::1"); err == nil {
		t.Errorf("resolveHostAddress([::1) = %q, nil; want an error", got)
	}
	if got, err := resolveHostAddress(context.Background(), "[::1]"); err != nil || got != "0:0:0:0:0:0:0:1" {
		t.Errorf("resolveHostAddress([::1]) = %q, %v", got, err)
	}
}

func TestMetricsProxy_status299IsSuccess(t *testing.T) {
	p := newMetricsServer(t, false, 299, "").proxy(t)
	if _, err := p.CollectTpPendingTasks(ctx); err != nil {
		t.Errorf("a 299 response is a success, got %v", err)
	}
}

// A successful submit logs nothing; the handler runs.
func TestDispatchNotification_successLogsNoFailure(t *testing.T) {
	buf := captureLogs(t)
	api := newRepairAPI(t)
	api.repairID("repair-5")
	p := api.proxy()
	h := &recorder{}
	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	status, message := "START", "m"
	p.dispatchNotification(repairNo, "repair-5", 0, mgmtapi.StatusChange{Status: &status, Message: &message})
	flush(t, p, repairNo)
	if n := len(h.calls()); n != 1 {
		t.Fatalf("handler calls = %d, want 1", n)
	}
	if strings.Contains(buf.String(), "Failed to submit notification") {
		t.Errorf("a successful dispatch logged a failure: %s", buf.String())
	}
}

// A pass whose job entry is processed without error or panic logs no failure.
func TestNotificationsTracker_successLogsNoFailure(t *testing.T) {
	buf := captureLogs(t)
	api := newRepairAPI(t)
	api.repairID("repair-6")
	p := api.proxy()
	h := &recorder{}
	repairNo := trigger(t, p, core.RepairTypeSubrangeFull, h, nil)
	api.job("repair-6", statusJob("repair-6", "START"))
	p.notificationsTracker(ctx)
	flush(t, p, repairNo)
	if n := len(h.calls()); n != 1 {
		t.Fatalf("handler calls = %d, want 1", n)
	}
	if strings.Contains(buf.String(), "Failed to process jobTracker entry") {
		t.Errorf("a successful pass logged a failure: %s", buf.String())
	}
}
