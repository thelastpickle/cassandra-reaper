package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeReaper records the /login and /cluster/auth requests it gets.
type fakeReaper struct {
	mu       sync.Mutex
	logins   []url.Values
	clusters []url.Values
	auth     []string // Authorization of each /cluster/auth
	noLogin  bool     // /login answers 404, as with access control off
	badSeed  string   // /cluster/auth answers 400 for this seedHost
}

func (f *fakeReaper) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == "POST" && r.URL.Path == "/login":
		if f.noLogin {
			http.NotFound(w, r)
			return
		}
		f.logins = append(f.logins, r.PostForm)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"username":"u","token":"tok","roles":["operator"]}`))
	case r.Method == "POST" && r.URL.Path == "/cluster/auth":
		f.clusters = append(f.clusters, r.PostForm)
		f.auth = append(f.auth, r.Header.Get("Authorization"))
		if r.PostForm.Get("seedHost") == f.badSeed {
			http.Error(w, "nope", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"name":"c","seed_hosts":["` + r.PostForm.Get("seedHost") + `"]}`))
	default:
		http.NotFound(w, r)
	}
}

// listen returns a listener on a free local port, closed at cleanup, and its port.
func listen(t *testing.T) (net.Listener, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	return ln, port
}

func startFakeReaper(t *testing.T, f *fakeReaper) string {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	return port
}

func TestRegisterClusters_missingArguments(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "The register-clusters command needs its 1st argument to be a 'host:port,...' string pointing to C* nodes to repair\n"},
		{[]string{""}, "The register-clusters command needs its 1st argument to be a 'host:port,...' string pointing to C* nodes to repair\n"},
		{[]string{"h:7199"}, "The register-clusters command needs additional argument indicating the Reaper host\n"},
		{[]string{"h", "reaper", "8080"}, "The register-clusters command needs each seed as host:port, got \"h\"\n"},
		{[]string{"h:x", "reaper", "8080"}, "The register-clusters command needs each seed as host:port, got \"h:x\"\n"},
	} {
		var out strings.Builder
		if code := run(context.Background(), append([]string{"register-clusters"}, tc.args...), nil, &out, &out); code != 1 {
			t.Errorf("%q: exit code = %d, want 1", tc.args, code)
		}
		if out.String() != tc.want {
			t.Errorf("%q: output = %q, want %q", tc.args, out.String(), tc.want)
		}
	}
}

func TestRegisterClusters_logsInAndAddsEachSeed(t *testing.T) {
	f := &fakeReaper{}
	reaperPort := startFakeReaper(t, f)
	_, seedPort1 := listen(t)
	_, seedPort2 := listen(t)
	seeds := "127.0.0.1:" + seedPort1 + ",localhost:" + seedPort2
	env := []string{"REAPER_AUTH_USER=u", "REAPER_AUTH_PASSWORD=p"}
	var out strings.Builder
	if code := run(context.Background(), []string{"register-clusters", seeds, "127.0.0.1", reaperPort}, env, &out, &out); code != 0 {
		t.Fatalf("exit code = %d, want 0; output %s", code, out.String())
	}
	for _, want := range []string{
		"Checking if 127.0.0.1:" + reaperPort + " is up ...\n127.0.0.1:" + reaperPort + " is up!\n",
		"Checking if localhost:" + seedPort2 + " is up ...\nlocalhost:" + seedPort2 + " is up!\n",
		"# Logging in...\nYou are now authenticated to Reaper.\n",
		"# Registering Cassandra cluster with seed host: 127.0.0.1 and jmx port: " + seedPort1 + "\n# Registration succeeded:\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output lacks %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "Defaulting") {
		t.Errorf("defaults announced although everything was given:\n%s", out.String())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.logins) != 2 || len(f.clusters) != 2 {
		t.Fatalf("%d logins and %d clusters, want 2 and 2", len(f.logins), len(f.clusters))
	}
	if got := f.logins[0].Encode(); got != "password=p&rememberMe=false&username=u" {
		t.Errorf("login form = %s", got)
	}
	if got := f.clusters[0].Encode(); got != "jmxPort="+seedPort1+"&seedHost=127.0.0.1" {
		t.Errorf("first cluster form = %s", got)
	}
	if got := f.clusters[1].Encode(); got != "jmxPort="+seedPort2+"&seedHost=localhost" {
		t.Errorf("second cluster form = %s", got)
	}
	if f.auth[0] != "Bearer tok" {
		t.Errorf("Authorization = %q, want Bearer tok", f.auth[0])
	}
}

func TestRegisterClusters_defaultsAndNoAuth(t *testing.T) {
	f := &fakeReaper{noLogin: true, badSeed: "localhost"}
	reaperPort := startFakeReaper(t, f)
	_, seedPort := listen(t)
	var out strings.Builder
	code := run(context.Background(), []string{"register-clusters", "localhost:" + seedPort + ",127.0.0.1:" + seedPort, "127.0.0.1", reaperPort}, nil, &out, &out)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; output %s", code, out.String())
	}
	for _, want := range []string{
		"The register-clusters command did not find a value for the REAPER_AUTH_USER environment variable. Defaulting to the admin user.\n",
		"The register-clusters command did not find a value for the REAPER_AUTH_PASSWORD environment variable. Defaulting to the default admin password.\n",
		"# HTTP request failed with err: 404 Not Found for url: http://127.0.0.1:" + reaperPort + "/login\n",
		"# HTTP request failed with err: 400 Bad Request for url: http://127.0.0.1:" + reaperPort + "/cluster/auth\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output lacks %q:\n%s", want, out.String())
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.clusters) != 2 || f.auth[1] != "" {
		t.Errorf("clusters %v, auth %q: want both seeds, without a token", f.clusters, f.auth)
	}
}

func TestRegisterClusters_defaultPortAndCancel(t *testing.T) {
	old := waitRetryInterval
	waitRetryInterval = 10 * time.Millisecond
	t.Cleanup(func() { waitRetryInterval = old })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out strings.Builder
	env := []string{"REAPER_AUTH_USER=u", "REAPER_AUTH_PASSWORD=p"}
	if code := run(ctx, []string{"register-clusters", "h:7199", "reaper.invalid"}, env, &out, &out); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	want := "The register-clusters command takes additional argument indicating the Reaper port. Defaulting to 8080\n" +
		"Checking if reaper.invalid:8080 is up ...\n"
	if !strings.HasPrefix(out.String(), want) {
		t.Errorf("output = %q, want prefix %q", out.String(), want)
	}
}

func TestRegisterClusters_waitsForThePort(t *testing.T) {
	old := waitRetryInterval
	waitRetryInterval = 50 * time.Millisecond
	t.Cleanup(func() { waitRetryInterval = old })
	// A port nobody listens on, opened by the fake Reaper after a few retries.
	ln, reaperPort := listen(t)
	_ = ln.Close()
	_, seedPort := listen(t)
	f := &fakeReaper{}
	// An httptest.Server, not http.Serve: Close waits for its connections to end, so none of
	// their goroutines outlives the test (one reading time.Local raced with the next test's
	// startup writing it).
	served := make(chan *httptest.Server, 1)
	go func() {
		time.Sleep(200 * time.Millisecond)
		l, err := net.Listen("tcp", "127.0.0.1:"+reaperPort)
		if err != nil {
			served <- nil
			return
		}
		srv := &httptest.Server{Listener: l, Config: &http.Server{Handler: f}}
		srv.Start()
		served <- srv
	}()
	t.Cleanup(func() {
		if srv := <-served; srv != nil {
			srv.Close()
		}
	})
	var out syncBuffer
	env := []string{"REAPER_AUTH_USER=u", "REAPER_AUTH_PASSWORD=p"}
	if code := run(context.Background(), []string{"register-clusters", "127.0.0.1:" + seedPort, "127.0.0.1", reaperPort}, env, &out, &out); code != 0 {
		t.Fatalf("exit code = %d, want 0; output %s", code, out.String())
	}
	if want := "127.0.0.1 is not yet up, will retry in 50ms\n"; !strings.Contains(out.String(), want) {
		t.Errorf("output lacks %q:\n%s", want, out.String())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.clusters) != 1 {
		t.Errorf("%d clusters added, want 1", len(f.clusters))
	}
}
