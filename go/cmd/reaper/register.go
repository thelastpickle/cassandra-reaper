package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// waitRetryInterval is entrypoint.sh's `sleep 20` between two port checks; tests shorten it.
var waitRetryInterval = 20 * time.Second

// dialTimeout bounds one port check (nc -z has no timeout of its own; the OS's applies).
const dialTimeout = 5 * time.Second

// registerHTTPTimeout bounds each request to Reaper (spreaper's requests calls have none).
const registerHTTPTimeout = time.Minute

// seedAddr is one host:port of the register-clusters seed list.
type seedAddr struct{ host, port string }

// runRegisterClusters registers each seed's cluster with a running Reaper, as entrypoint.sh's
// register-clusters does with spreaper login and spreaper add-cluster. Its messages are the
// script's and spreaper's, on stdout. A failed login or registration is printed and the next
// seed follows; the exit code is 0 then, as the script's. It is 1 for missing or invalid
// arguments, or when ctx ends while waiting.
//
// Java: src/server/src/main/docker/entrypoint.sh (register-clusters), src/packaging/bin/spreaper
// (login, add_cluster)
func runRegisterClusters(ctx context.Context, args, environ []string, stdout io.Writer) int {
	arg := func(i int) string {
		if i < len(args) {
			return args[i]
		}
		return ""
	}
	if arg(0) == "" {
		fmt.Fprintln(stdout, "The register-clusters command needs its 1st argument to be a 'host:port,...' string pointing to C* nodes to repair")
		return 1
	}
	if arg(1) == "" {
		fmt.Fprintln(stdout, "The register-clusters command needs additional argument indicating the Reaper host")
		return 1
	}
	reaperHost, reaperPort := arg(1), arg(2)
	// Deviation: the script takes each seed's port with `cut -d':' -f2`, which is the host when
	// there is no colon, and then waits for that "port" forever. Go refuses it upfront.
	var seeds []seedAddr
	for _, s := range strings.Fields(strings.ReplaceAll(arg(0), ",", " ")) {
		host, port, _ := strings.Cut(s, ":")
		if _, err := strconv.ParseUint(port, 10, 16); err != nil || host == "" {
			fmt.Fprintf(stdout, "The register-clusters command needs each seed as host:port, got %q\n", s)
			return 1
		}
		seeds = append(seeds, seedAddr{host, port})
	}
	if reaperPort == "" {
		fmt.Fprintln(stdout, "The register-clusters command takes additional argument indicating the Reaper port. Defaulting to 8080")
		reaperPort = "8080"
	}
	env := environMap(environ)
	username, password := env["REAPER_AUTH_USER"], env["REAPER_AUTH_PASSWORD"]
	if username == "" {
		fmt.Fprintln(stdout, "The register-clusters command did not find a value for the REAPER_AUTH_USER environment variable. Defaulting to the admin user.")
		username = "admin"
	}
	if password == "" {
		fmt.Fprintln(stdout, "The register-clusters command did not find a value for the REAPER_AUTH_PASSWORD environment variable. Defaulting to the default admin password.")
		password = "admin"
	}

	if !waitFor(ctx, stdout, reaperHost, reaperPort) {
		return 1
	}
	// spreaper's default scheme; --reaper-use-ssl is not passed by the script.
	r := &reaperCaller{
		base:   "http://" + net.JoinHostPort(reaperHost, reaperPort) + "/",
		client: &http.Client{Timeout: registerHTTPTimeout},
		out:    stdout,
	}
	for _, s := range seeds {
		if !waitFor(ctx, stdout, s.host, s.port) {
			return 1
		}
		token := r.login(ctx, username, password)
		r.addCluster(ctx, token, s)
	}
	return 0
}

// environMap maps environ's NAME=value entries; the first of a repeated name wins.
func environMap(environ []string) map[string]string {
	m := make(map[string]string, len(environ))
	for _, kv := range environ {
		if name, value, ok := strings.Cut(kv, "="); ok {
			if _, seen := m[name]; !seen {
				m[name] = value
			}
		}
	}
	return m
}

// waitFor dials host:port until it answers, every waitRetryInterval. It returns false when
// ctx ends first.
//
// Java: entrypoint.sh wait_for
func waitFor(ctx context.Context, out io.Writer, host, port string) bool {
	fmt.Fprintf(out, "Checking if %s:%s is up ...\n", host, port)
	d := net.Dialer{Timeout: dialTimeout}
	for {
		if ctx.Err() != nil {
			return false
		}
		if c, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, port)); err == nil {
			_ = c.Close()
			fmt.Fprintf(out, "%s:%s is up!\n", host, port)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		fmt.Fprintf(out, "%s is not yet up, will retry in %v\n", host, waitRetryInterval)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(waitRetryInterval):
		}
	}
}

// reaperCaller is spreaper's ReaperCaller: form posts to one Reaper.
type reaperCaller struct {
	base   string
	client *http.Client
	out    io.Writer
}

// postForm posts form to endpoint with an optional bearer token and returns the body of a 2xx
// response. Otherwise it prints spreaper's "# HTTP request failed with err: ..." and returns
// false.
//
// Java: spreaper ReaperCaller.postFormData and _http_req (raise_for_status)
func (r *reaperCaller) postForm(ctx context.Context, endpoint, token string, form url.Values) ([]byte, bool) {
	target := r.base + endpoint
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(form.Encode()))
	if err != nil {
		fmt.Fprintf(r.out, "# HTTP request failed with err: %v\n", err)
		return nil, false
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		fmt.Fprintf(r.out, "# HTTP request failed with err: %v\n", err)
		return nil, false
	}
	defer resp.Body.Close() //nolint:errcheck // response body, only read: ReadAll's error is the one that matters
	body, err := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		fmt.Fprintf(r.out, "# HTTP request failed with err: %s for url: %s\n", resp.Status, target)
		return nil, false
	}
	if err != nil {
		fmt.Fprintf(r.out, "# HTTP request failed with err: %v\n", err)
		return nil, false
	}
	return body, true
}

// login returns the JWT for username, or "" when the login fails (access control off answers
// 404): the script goes on with the next command then.
//
// Java: spreaper ReaperCLI.login
func (r *reaperCaller) login(ctx context.Context, username, password string) string {
	fmt.Fprintln(r.out, "# Logging in...")
	body, ok := r.postForm(ctx, "login", "", url.Values{
		"username": {username}, "password": {password}, "rememberMe": {"false"},
	})
	if !ok {
		return ""
	}
	var reply struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &reply); err != nil || reply.Token == "" {
		fmt.Fprintf(r.out, "# Login reply has no token: %s\n", body)
		return ""
	}
	fmt.Fprintln(r.out, "You are now authenticated to Reaper.")
	return reply.Token
}

// addCluster registers the cluster s belongs to.
//
// Java: spreaper ReaperCLI.add_cluster (jmxUsername and jmxPassword are None, so not sent)
func (r *reaperCaller) addCluster(ctx context.Context, token string, s seedAddr) {
	fmt.Fprintf(r.out, "# Registering Cassandra cluster with seed host: %s and jmx port: %s\n", s.host, s.port)
	body, ok := r.postForm(ctx, "cluster/auth", token, url.Values{"seedHost": {s.host}, "jmxPort": {s.port}})
	if !ok {
		return
	}
	fmt.Fprintln(r.out, "# Registration succeeded:")
	var pretty bytes.Buffer
	if json.Indent(&pretty, body, "", "  ") == nil {
		body = pretty.Bytes()
	}
	fmt.Fprintf(r.out, "%s\n", body)
}
