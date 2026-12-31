package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// syncBuffer is a bytes.Buffer safe for the logger and the test at once.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

const seed = "127.0.0.1"

// fakeCluster is a one-node cluster "testcluster" behind seed, with one keyspace and table.
func fakeCluster() *enginetest.FakeConnectionFactory {
	f := enginetest.NewFakeConnectionFactory()
	f.Proxy(seed).Stub(func(p *enginetest.FakeProxy) {
		p.GetClusterNameFn = func(context.Context) string { return "testcluster" }
		p.GetPartitionerFn = func(context.Context) (string, error) { return "org.apache.cassandra.dht.Murmur3Partitioner", nil }
		p.GetLiveNodesFn = func(context.Context) ([]string, error) { return []string{seed}, nil }
		p.GetCassandraVersionFn = func(context.Context) string { return "4.1.0" }
		p.GetKeyspacesFn = func(context.Context) []string { return []string{"ks"} }
		p.GetTablesForKeyspaceFn = func(context.Context, string) ([]core.Table, error) {
			return []core.Table{{Name: "t", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"}}, nil
		}
		p.GetEndpointToHostIDFn = func(context.Context) map[string]string { return map[string]string{seed: "host-1"} }
		p.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
	})
	return f
}

type started struct {
	app, admin         string   // base URLs
	appAddr, adminAddr net.Addr // the first application and admin addresses
	out                *syncBuffer
	cancel             context.CancelFunc
	done               chan int // the exit code
}

// startServer runs runServer in-process with environ and the fake cluster, and waits for it
// to be ready.
func startServer(t *testing.T, environ []string) *started {
	t.Helper()
	return startServerWith(t, environ, nil)
}

// startServerWith is startServer with stub changing the fake cluster first.
func startServerWith(t *testing.T, environ []string, stub func(*enginetest.FakeConnectionFactory)) *started {
	t.Helper()
	return startServerOf(t, "", environ, stub)
}

// startServerOf is startServerWith for the configuration file file ("" for Docker mode).
func startServerOf(t *testing.T, file string, environ []string, stub func(*enginetest.FakeConnectionFactory)) *started {
	t.Helper()
	factory := fakeCluster()
	if stub != nil {
		stub(factory)
	}
	return startServerDeps(t, file, environ, appDeps{factory: factory})
}

// startTimeout is long: on a busy CI machine, creating the tables of a keyspace alone has taken 10 s.
const startTimeout = time.Minute

// startServerDeps is startServerOf with deps (the fake cluster when deps.factory is nil); it
// sets deps.ready.
func startServerDeps(t *testing.T, file string, environ []string, deps appDeps) *started {
	t.Helper()
	if deps.factory == nil {
		deps.factory = fakeCluster()
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &started{out: &syncBuffer{}, cancel: cancel, done: make(chan int, 1)}
	ready := make(chan [2]net.Addr, 1)
	deps.ready = func(app, admin net.Addr) { ready <- [2]net.Addr{app, admin} }
	var errOut syncBuffer
	go func() { s.done <- runServer(ctx, file, environ, s.out, &errOut, deps) }()
	select {
	case addrs := <-ready:
		s.appAddr, s.adminAddr = addrs[0], addrs[1]
		s.app, s.admin = "http://"+addrs[0].String(), "http://"+addrs[1].String()
	case code := <-s.done:
		t.Fatalf("runServer returned %d before ready; stderr %q; log %s", code, errOut.String(), s.out)
	case <-time.After(startTimeout):
		cancel()
		t.Fatalf("not ready after %v; log %s", startTimeout, s.out)
	}
	t.Cleanup(func() {
		cancel()
		select {
		case <-s.done:
		case <-time.After(40 * time.Second):
		}
	})
	return s
}

// stop cancels the server's context, standing in for SIGTERM, and returns the exit code.
func (s *started) stop(t *testing.T, within time.Duration) int {
	t.Helper()
	start := time.Now()
	s.cancel()
	select {
	case code := <-s.done:
		s.done <- code // for the cleanup
		if d := time.Since(start); d > within {
			t.Errorf("shutdown took %v, want under %v", d, within)
		}
		return code
	case <-time.After(within):
		t.Fatalf("still running %v after cancel; log %s", within, s.out)
		return -1
	}
}

var client = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second}

func do(t *testing.T, method, target string, form url.Values) (int, string, http.Header) {
	t.Helper()
	var body io.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequest(method, target, body)
	if err != nil {
		t.Fatal(err)
	}
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck // response body, only read
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

// TestMain sets the process zone to Europe/Paris before any test, standing in for TZ, and runs a
// command that is refused: it must switch the zone to UTC. Doing both here, before any server or
// Cassandra session runs, keeps the race detector quiet; time.Local is never restored, as every
// command sets UTC. loggingtest.Install checks the records logged before a command sets its own
// default logger.
func TestMain(m *testing.M) {
	if paris, err := time.LoadLocation("Europe/Paris"); err == nil {
		time.Local = paris
	}
	run(context.Background(), []string{"server", "/missing.yaml"}, nil, io.Discard, io.Discard)
	os.Exit(loggingtest.Install(m))
}

func TestServer_startServeAndStop(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()

	s := startServer(t, validEnviron(t))
	log := s.out.String()
	for _, want := range []string{"reaper dev", "Effective configuration", "Initialization complete!", "Reaper is ready to get things done!"} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q", want)
		}
	}
	if i, j := strings.Index(log, "Initialization complete!"), strings.Index(log, "Started application connector"); i < j {
		t.Errorf("Initialization complete! logged before the HTTP servers started")
	}
	if time.Local != time.UTC {
		t.Errorf("time.Local = %v, want UTC", time.Local)
	}

	if code, body, _ := do(t, "GET", s.app+"/ping", nil); code != 204 {
		t.Errorf("GET /ping = %d %s, want 204", code, body)
	}
	if code, body, _ := do(t, "GET", s.admin+"/healthcheck", nil); code != 200 {
		t.Errorf("GET /healthcheck = %d %s, want 200", code, body)
	}
	if code, body, _ := do(t, "GET", s.admin+"/prometheusMetrics", nil); code != 200 {
		t.Errorf("GET /prometheusMetrics = %d %s, want 200", code, body)
	}
	if code, body, _ := do(t, "POST", s.app+"/cluster?seedHost="+seed, nil); code != 201 {
		t.Fatalf("POST /cluster = %d %s, want 201", code, body)
	}

	// A trigger time without an offset is read in the process zone: UTC, whatever TZ says.
	code, body, hdr := do(t, "POST", s.app+"/repair_schedule?"+url.Values{
		"clusterName": {"testcluster"}, "keyspace": {"ks"}, "owner": {"me"},
		"scheduleDaysBetween": {"1"}, "scheduleTriggerTime": {"2100-01-02T03:04:05"},
	}.Encode(), nil)
	if code != 201 {
		t.Fatalf("POST /repair_schedule = %d %s, want 201", code, body)
	}
	_, body, _ = do(t, "GET", hdr.Get("Location"), nil)
	var sched struct {
		NextActivation string `json:"next_activation"`
	}
	if err := json.Unmarshal([]byte(body), &sched); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	if want := "2100-01-02T03:04:05Z"; sched.NextActivation != want {
		t.Errorf("next_activation = %q, want %q", sched.NextActivation, want)
	}

	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	log = s.out.String()
	for _, want := range []string{"Reaper is shutting down", "SQLite connection closed", "Reaper stopped"} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q", want)
		}
	}
	if _, err := net.DialTimeout("tcp", strings.TrimPrefix(s.app, "http://"), time.Second); err == nil {
		t.Errorf("app port still accepts connections after shutdown")
	}
	waitGoroutines(t, goroutinesBefore)
}

// waitGoroutines fails if more goroutines than before remain once shutdown is over.
func waitGoroutines(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			t.Fatalf("%d goroutines after shutdown, %d before:\n%s", runtime.NumGoroutine(), before, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestServer_startupErrorExits1(t *testing.T) {
	env := append([]string{"REAPER_AUTH_ENABLED=true"}, validEnviron(t)...) // no user: auth.New refuses (the first value wins)
	var out, errOut syncBuffer
	code := runServer(context.Background(), "", env, &out, &errOut, appDeps{factory: fakeCluster()})
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	// CFG-15 (decided change 1): the image's pattern; the error's text follows on its own line,
	// as logback's implicit %ex prints a throwable.
	if !strings.Contains(out.String(), "] [main] i.c.ReaperApplication - Reaper failed to start \nACCESS CONTROL: User configuration missing username.") {
		t.Errorf("log lacks auth.New's error: %s", out.String())
	}
	if !strings.Contains(out.String(), "SQLite connection closed") {
		t.Errorf("storage not closed after the failed start: %s", out.String())
	}
}

func TestServer_portInUseExits1(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck // test listener, nothing to flush
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	env := append([]string{"REAPER_SERVER_APP_PORT=" + port}, validEnviron(t)...)
	var out, errOut syncBuffer
	if code := runServer(context.Background(), "", env, &out, &errOut, appDeps{factory: fakeCluster()}); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(out.String(), "listen on") {
		t.Errorf("log lacks the bind error: %s", out.String())
	}
}

func TestServer_autoSchedulingStartsAndStops(t *testing.T) {
	s := startServer(t, append([]string{"REAPER_AUTO_SCHEDULING_ENABLED=true"}, validEnviron(t)...))
	if !strings.Contains(s.out.String(), "Starting new AutoSchedulingManager instance") {
		t.Errorf("auto-scheduling not started: %s", s.out)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
}

// TestServer_stopsWithARunningRepair starts a repair whose segment never finishes and checks
// that shutdown still ends within 5 s.
func TestServer_stopsWithARunningRepair(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	triggered := make(chan struct{}, 16)
	stub := func(f *enginetest.FakeConnectionFactory) {
		f.Proxy(seed).Stub(func(p *enginetest.FakeProxy) {
			p.GetTokensFn = func(context.Context) []*big.Int { return []*big.Int{big.NewInt(0)} }
			p.GetRangeToEndpointMapFn = func(context.Context, string) (management.RangeToEndpoints, error) {
				return management.RangeToEndpoints{{Range: []string{"0", "0"}, Endpoints: []string{seed}}}, nil
			}
			p.GetTokenToEndpointMapFn = func(context.Context) map[string]string { return map[string]string{"0": seed} }
			p.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
				[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
				triggered <- struct{}{}
				return 1, nil // no notification follows: the segment stays RUNNING
			}
		})
	}
	s := startServerWith(t, validEnviron(t), stub)
	if code, body, _ := do(t, "POST", s.app+"/cluster?seedHost="+seed, nil); code != 201 {
		t.Fatalf("POST /cluster = %d %s", code, body)
	}
	code, body, hdr := do(t, "POST", s.app+"/repair_run?clusterName=testcluster&keyspace=ks&owner=me", nil)
	if code != 201 {
		t.Fatalf("POST /repair_run = %d %s", code, body)
	}
	if code, body, _ := do(t, "PUT", hdr.Get("Location")+"/state/RUNNING", nil); code != 200 {
		t.Fatalf("PUT state RUNNING = %d %s", code, body)
	}
	select {
	case <-triggered:
	case <-time.After(15 * time.Second):
		t.Fatalf("no repair triggered; log %s", s.out)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)
}

// The facade gets clusterTimeoutInDays and datacenterAvailability from the config; in env mode
// FromImage gives Java's getter default, 7.
//
// Java: ClusterFacade reads context.config.getClusterTimeoutInDays()
func TestClusterFacadeConfig_fromConfig(t *testing.T) {
	cfg, _, err := config.FromImage(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	want := management.ClusterFacadeConfig{DatacenterAvailability: cfg.DatacenterAvailability, ClusterTimeoutInDays: 7}
	if got := clusterFacadeConfig(cfg, nil, core.Node{}); got != want {
		t.Errorf("env defaults: %+v, want %+v", got, want)
	}
	cfg.ClusterTimeoutInDays = 3
	cfg.DatacenterAvailability = config.DatacenterAvailabilityEach
	want = management.ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityEach, ClusterTimeoutInDays: 3}
	if got := clusterFacadeConfig(cfg, nil, core.Node{}); got != want {
		t.Errorf("configured: %+v, want %+v", got, want)
	}
	shared := &sharedStore{}
	want.Operations = shared
	cfg.EnforcedLocalNode = "10.0.0.7"
	want.EnforcedLocalNode, want.LocalNode = "10.0.0.7", "10.0.0.8"
	if got := clusterFacadeConfig(cfg, shared, core.Node{Hostname: "10.0.0.8"}); got != want {
		t.Errorf("shared storage: %+v, want %+v", got, want)
	}
}

// sharedStore is a storage that several instances share, and its operations DAO.
type sharedStore struct {
	storage.Store
	storage.Distributed
	storage.OperationsDAO
}

func (s *sharedStore) OperationsDao() storage.OperationsDAO { return s }

// startServerFile is startServer for reaper server <file>.
func startServerFile(t *testing.T, file string, environ []string) *started {
	t.Helper()
	return startServerOf(t, file, environ, nil)
}

func TestServer_fileServes(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	s := startServerFile(t, configFile(t, ""), nil)
	if code, body, _ := do(t, "GET", s.app+"/ping", nil); code != 204 {
		t.Errorf("GET /ping = %d %s, want 204", code, body)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)
}

// A file's ${REAPER_AUTH_PASSWORD} is the user's password; the value is never printed.
func TestServer_fileAuthPassword(t *testing.T) {
	const password = "pw-from-env"
	path := configFile(t, `accessControl:
  enabled: true
  sessionTimeout: PT10M
  jwt:
    secret: "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm"
  users:
    - username: admin
      password: "${REAPER_AUTH_PASSWORD}"
      roles: [operator]
`)
	s := startServerFile(t, path, []string{"REAPER_AUTH_PASSWORD=" + password})
	if code, body, _ := do(t, "POST", s.app+"/login", url.Values{"username": {"admin"}, "password": {password}}); code != 200 {
		t.Errorf("login with the variable's password = %d %s, want 200", code, body)
	}
	if code, _, _ := do(t, "POST", s.app+"/login", url.Values{"username": {"admin"}, "password": {"other"}}); code != 401 && code != 403 {
		t.Errorf("login with another password = %d, want 401 or 403", code)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	if strings.Contains(s.out.String(), password) {
		t.Errorf("the password shows in the log:\n%s", s.out)
	}
}

// Review Focus 5 and the CFG-14 note: server.requestLog in file mode.
func TestServer_fileRequestLog(t *testing.T) {
	accessLine := regexp.MustCompile(`"GET /ping HTTP/1.1" 204 `)
	logFile := filepath.Join(t.TempDir(), "requests.log")
	for _, c := range []struct {
		name, block      string
		stdout, fileLine bool
	}{
		{"file appender", "  requestLog:\n    appenders:\n      - type: file\n        currentLogFilename: " + logFile + "\n        archive: false\n", false, true},
		{"absent", "", true, false},
		{"no appenders", "  requestLog:\n    appenders: []\n", false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := configFile(t, "")
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(b, c.block...), 0o600); err != nil {
				t.Fatal(err)
			}
			s := startServerFile(t, path, nil)
			if code, _, _ := do(t, "GET", s.app+"/ping", nil); code != 204 {
				t.Errorf("GET /ping = %d", code)
			}
			if code := s.stop(t, 5*time.Second); code != 0 {
				t.Errorf("exit code = %d", code)
			}
			if got := len(accessLine.FindAllString(s.out.String(), -1)); got != map[bool]int{true: 1}[c.stdout] {
				t.Errorf("%d access lines on stdout:\n%s", got, s.out)
			}
			if c.fileLine {
				b, err := os.ReadFile(logFile)
				if err != nil {
					t.Fatal(err)
				}
				if got := len(accessLine.FindAll(b, -1)); got != 1 {
					t.Errorf("%d access lines in the file:\n%s", got, b)
				}
			}
		})
	}
}

// Acceptance: Java's packaged cassandra-reaper-memory.yaml, with what Go needs added (ticket
// correction: the Management API, a storage directory, a writable log directory, ports 0, and
// the four variables its ${…} need: the commented-out read-only user's two are substituted too,
// as javacli/packaged-sample captures).
func TestServer_javaPackagedMemorySample(t *testing.T) {
	b, err := os.ReadFile("testdata/cassandra-reaper-memory.yaml")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	s := string(b)
	for _, r := range [][2]string{{"port: 8080", "port: 0"}, {"port: 8081", "port: 0"}, {"/var/log/cassandra-reaper", filepath.Join(dir, "log")}} {
		if !strings.Contains(s, r[0]) {
			t.Fatalf("the sample lacks %q", r[0])
		}
		s = strings.ReplaceAll(s, r[0], r[1])
	}
	s += "\npersistenceStoragePath: " + filepath.Join(dir, "storage") + "\nhttpManagement:\n  enabled: true\n"
	path := filepath.Join(dir, "cassandra-reaper.yml")
	if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
	java, err := os.ReadFile("testdata/javacli/packaged-sample.out")
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"server", path}, []string{"REAPER_AUTH_USER=u", "REAPER_AUTH_PASSWORD=p"}, &out, &errOut); code != 1 ||
		errOut.String() != "reaper: "+string(java) {
		t.Errorf("without REAPER_READ_USER: exit %d, stderr %q, want 1 and %q", code, errOut.String(), java)
	}
	srv := startServerFile(t, path, []string{"REAPER_AUTH_USER=u", "REAPER_AUTH_PASSWORD=p", "REAPER_READ_USER=", "REAPER_READ_USER_PASSWORD="})
	if code, body, _ := do(t, "GET", srv.app+"/ping", nil); code != 204 {
		t.Errorf("GET /ping = %d %s, want 204", code, body)
	}
	if code := srv.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	log, err := os.ReadFile(filepath.Join(dir, "log", "reaper.log"))
	if err != nil || !strings.Contains(string(log), "Reaper is ready to get things done!") {
		t.Errorf("reaper.log: %v\n%s", err, log)
	}
}
