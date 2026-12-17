package contract

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// fake is a server playing Java or Go: handle answers every request but /login.
type fake struct {
	mu     sync.Mutex
	token  string
	seen   []*http.Request
	bodies []string
	handle func(w http.ResponseWriter, r *http.Request)
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.seen = append(f.seen, r)
	f.bodies = append(f.bodies, string(b))
	f.mu.Unlock()
	if r.URL.Path == "/login" {
		form, _ := url.ParseQuery(string(b))
		if r.Method != http.MethodPost || form.Get("username") != "admin" || form.Get("password") != "pw" ||
			form.Get("rememberMe") != "false" || r.Header.Get("Content-Type") != "application/x-www-form-urlencoded" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"token": f.token, "username": "admin", "roles": []string{"operator"}})
		return
	}
	f.handle(w, r)
}

func (f *fake) last() *http.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen[len(f.seen)-1]
}

func jsonHandler(status int, body string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func newPair(t *testing.T, java, gof func(http.ResponseWriter, *http.Request)) (*Runner, *fake, *fake) {
	t.Helper()
	fj := &fake{token: "tok-java", handle: java}
	fg := &fake{token: "tok-go", handle: gof}
	sj, sg := httptest.NewServer(fj), httptest.NewServer(fg)
	t.Cleanup(sj.Close)
	t.Cleanup(sg.Close)
	r := NewRunner(
		Server{Name: "java", BaseURL: sj.URL, User: "admin", Password: "pw"},
		Server{Name: "go", BaseURL: sg.URL, User: "admin", Password: "pw"})
	if err := r.Login(context.Background()); err != nil {
		t.Fatalf("Login: %v", err)
	}
	return r, fj, fg
}

func run(r *Runner, c Case) CaseResult { return r.Run(context.Background(), c) }

func wantResult(t *testing.T, res CaseResult, want string) {
	t.Helper()
	if res.Result != want {
		t.Fatalf("result = %s, want %s:\n%s", res.Result, want, res)
	}
}

func TestRunner_loginAndHeaders(t *testing.T) {
	ok := jsonHandler(200, `[]`)
	r, fj, fg := newPair(t, ok, ok)
	wantResult(t, run(r, Case{Name: "c", Request: Request{Path: "/cluster"}}), ResultPass)
	for _, f := range []*fake{fj, fg} {
		req := f.last()
		if got := req.Header.Get("Authorization"); got != "Bearer "+f.token {
			t.Errorf("Authorization = %q, want Bearer %s", got, f.token)
		}
		if got := req.Header.Get("Origin"); got != "http://contract.test" {
			t.Errorf("Origin = %q", got)
		}
		if req.Method != http.MethodGet || req.URL.Path != "/cluster" {
			t.Errorf("request = %s %s", req.Method, req.URL)
		}
	}
	run(r, Case{Name: "c", Request: Request{Method: http.MethodHead, Path: "/ping", NoAuth: true}})
	if got := fj.last().Header.Get("Authorization"); got != "" {
		t.Errorf("NoAuth sent Authorization %q", got)
	}
	if fj.last().Method != http.MethodHead {
		t.Errorf("method = %s", fj.last().Method)
	}
}

func TestRunner_loginFails(t *testing.T) {
	ok := jsonHandler(200, `[]`)
	_, fj, _ := newPair(t, ok, ok)
	s := httptest.NewServer(fj)
	defer s.Close()
	r := NewRunner(Server{Name: "java", BaseURL: s.URL, User: "admin", Password: "bad"}, Server{Name: "go", BaseURL: s.URL})
	err := r.Login(context.Background())
	if err == nil || !strings.Contains(err.Error(), "java") || !strings.Contains(err.Error(), "401") {
		t.Errorf("Login error = %v", err)
	}
}

func TestRunner_queryFormJSONSent(t *testing.T) {
	ok := jsonHandler(200, `{}`)
	r, fj, _ := newPair(t, ok, ok)
	run(r, Case{Name: "q", Request: Request{Method: "POST", Path: "/cluster", Query: url.Values{"seedHost": {"cassandra"}},
		Form: url.Values{"a": {"b"}}, Header: map[string]string{"X-Extra": "1"}}})
	req := fj.last()
	if req.URL.Query().Get("seedHost") != "cassandra" || req.Header.Get("Content-Type") != "application/x-www-form-urlencoded" ||
		fj.bodies[len(fj.bodies)-1] != "a=b" || req.Header.Get("X-Extra") != "1" {
		t.Errorf("form request = %v %v %q", req.URL, req.Header, fj.bodies[len(fj.bodies)-1])
	}
	run(r, Case{Name: "j", Request: Request{Method: "PATCH", Path: "/x", JSON: map[string]any{"owner": "me"}}})
	if fj.last().Header.Get("Content-Type") != "application/json" || fj.bodies[len(fj.bodies)-1] != `{"owner":"me"}` {
		t.Errorf("json request body = %q", fj.bodies[len(fj.bodies)-1])
	}
}

func TestRunner_equalAfterNormalisation(t *testing.T) {
	r, _, _ := newPair(t,
		jsonHandler(200, `{"id":"5b6c1a80-dd5e-11ee-9b0c-0242ac120002","nodes":["b","a"],"n":3}`),
		jsonHandler(200, `{"n":3.0,"nodes":["a","b"],"id":"0190f1b2-3c4d-7e8f-9a0b-1c2d3e4f5a6b"}`))
	res := run(r, Case{Name: "eq", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultPass)
	if res.Java.Status != 200 || res.Go.Status != 200 || res.Java.Headers["Content-Type"] != "application/json" {
		t.Errorf("sides = %+v %+v", res.Java, res.Go)
	}
}

func TestRunner_statusMismatch(t *testing.T) {
	r, _, _ := newPair(t, jsonHandler(200, `{}`), jsonHandler(201, `{}`))
	res := run(r, Case{Name: "s", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), "status: java 200, go 201") {
		t.Errorf("report = %s", res)
	}
}

func TestRunner_bodyMismatchHasDiff(t *testing.T) {
	r, _, _ := newPair(t, jsonHandler(200, `{"state":"RUNNING"}`), jsonHandler(200, `{"state":"PAUSED"}`))
	res := run(r, Case{Name: "b", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.Diff, "-  \"state\": \"RUNNING\"") || !strings.Contains(res.Diff, "+  \"state\": \"PAUSED\"") ||
		!strings.Contains(res.Diff, "--- java") || !strings.Contains(res.String(), res.Diff) {
		t.Errorf("diff = %s", res.Diff)
	}
}

func headerHandler(h map[string]string, status int) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		for k, v := range h {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
	}
}

func TestRunner_headers(t *testing.T) {
	r, _, _ := newPair(t,
		headerHandler(map[string]string{"Allow": "GET, POST", "Location": "http://java:8080/a?b=1", "Vary": "Accept-Encoding"}, 201),
		headerHandler(map[string]string{"Allow": "POST,GET", "Location": "http://127.0.0.1:1/a?b=1"}, 201))
	wantResult(t, run(r, Case{Name: "h", Request: Request{Path: "/x"}}), ResultPass)

	r, _, _ = newPair(t,
		headerHandler(map[string]string{"Access-Control-Allow-Origin": "*"}, 204),
		headerHandler(map[string]string{}, 204))
	res := run(r, Case{Name: "cors", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), `header Access-Control-Allow-Origin: java "*", go ""`) {
		t.Errorf("report = %s", res)
	}
	// StatusOnly skips headers and bodies.
	wantResult(t, run(r, Case{Name: "so", Request: Request{Path: "/x"}, Compare: CompareOpts{StatusOnly: true}}), ResultPass)
}

func TestRunner_extraHeader(t *testing.T) {
	r, _, _ := newPair(t,
		headerHandler(map[string]string{"Cache-Control": "no-cache"}, 404),
		headerHandler(map[string]string{}, 404))
	wantResult(t, run(r, Case{Name: "x", Request: Request{Path: "/x"}}), ResultPass)
	wantResult(t, run(r, Case{Name: "x", Request: Request{Path: "/x"}, Compare: CompareOpts{Headers: []string{"Cache-Control"}}}), ResultFail)
}

func textHandler(body string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, body)
	}
}

func TestRunner_text(t *testing.T) {
	r, _, _ := newPair(t, textHandler("run 5b6c1a80-dd5e-11ee-9b0c-0242ac120002 gone"), textHandler("run 0190f1b2-3c4d-7e8f-9a0b-1c2d3e4f5a6b gone"))
	res := run(r, Case{Name: "t", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.Diff, "-run 5b6c1a80") {
		t.Errorf("diff = %s", res.Diff)
	}
	wantResult(t, run(r, Case{Name: "t", Request: Request{Path: "/x"}, Compare: CompareOpts{Text: TextMaskUUIDs}}), ResultPass)
}

// Review Focus 3: a JSON Content-Type with a body that is not JSON is a mismatch, not a panic.
func TestRunner_invalidJSONBody(t *testing.T) {
	r, _, _ := newPair(t, jsonHandler(200, `{}`), jsonHandler(200, `<html>oops`))
	res := run(r, Case{Name: "bad", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), "go: invalid JSON") || res.Go.Body != "<html>oops" {
		t.Errorf("report = %s / body %q", res, res.Go.Body)
	}
}

func TestRunner_expectDifferent(t *testing.T) {
	r, _, _ := newPair(t, jsonHandler(200, `{"java":1}`), jsonHandler(404, `{"code":404,"message":"HTTP 404 Not Found"}`))
	res := run(r, Case{Name: "d", Request: Request{Path: "/snapshot/x"}, Compare: CompareOpts{ExpectDifferent: Dropped("snapshots")}})
	wantResult(t, res, ResultExpectedDifferent)
	if res.Reason != "dropped: snapshots" || res.Java.Status != 200 || res.Java.Body != `{"java":1}` {
		t.Errorf("result = %+v", res)
	}
	body := &Different{Reason: "r", Go: Expect{Status: 404, Body: `{"message":"HTTP 404 Not Found","code":404.0}`}}
	wantResult(t, run(r, Case{Name: "d", Request: Request{Path: "/x"}, Compare: CompareOpts{ExpectDifferent: body}}), ResultExpectedDifferent)
	body.Go.Body = `{"code":404}`
	wantResult(t, run(r, Case{Name: "d", Request: Request{Path: "/x"}, Compare: CompareOpts{ExpectDifferent: body}}), ResultFail)
	res = run(r, Case{Name: "d", Request: Request{Path: "/x"}, Compare: CompareOpts{ExpectDifferent: &Different{Reason: "r", Go: Expect{Status: 200}}}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), "go status 404, expected 200") {
		t.Errorf("report = %s", res)
	}

	tr, _, _ := newPair(t, textHandler("x"), textHandler("run 0190f1b2-3c4d-7e8f-9a0b-1c2d3e4f5a6b"))
	wantResult(t, run(tr, Case{Name: "t", Request: Request{Path: "/x"}, Compare: CompareOpts{Text: TextMaskUUIDs,
		ExpectDifferent: &Different{Reason: "r", Go: Expect{Body: "run <uuid>"}}}}), ResultExpectedDifferent)
	wantResult(t, run(tr, Case{Name: "t", Request: Request{Path: "/x"}, Compare: CompareOpts{
		ExpectDifferent: &Different{Reason: "r", Go: Expect{Body: "run <uuid>"}}}}), ResultFail)
}

// Each server gets its own captured values.
func TestRunner_captureAndExpand(t *testing.T) {
	idHandler := func(id string) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/repair_run" && r.Method == http.MethodPost {
				w.WriteHeader(201)
				_, _ = io.WriteString(w, `{"id":"`+id+`","segments":[{"n":7},{"n":8.5}],"ok":true}`)
				return
			}
			_, _ = io.WriteString(w, `{}`)
		}
	}
	r, fj, fg := newPair(t, idHandler("J"), idHandler("G"))
	res := run(r, Case{Name: "cap",
		Setup: []Request{{Method: "POST", Path: "/repair_run", Capture: map[string]string{"run": "id", "n": "segments.1.n", "ok": "ok"}}},
		Request: Request{Method: "PUT", Path: "/repair_run/{{run}}/state", Query: url.Values{"n": {"{{n}}"}},
			Form: url.Values{"f": {"{{ok}}"}}, JSON: nil}})
	wantResult(t, res, ResultPass)
	if got := fj.last().URL.String(); got != "/repair_run/J/state?n=8.5" {
		t.Errorf("java URL = %s", got)
	}
	if got := fg.last().URL.String(); got != "/repair_run/G/state?n=8.5" {
		t.Errorf("go URL = %s", got)
	}
	if got := fg.bodies[len(fg.bodies)-1]; got != "f=true" {
		t.Errorf("go form = %q", got)
	}
	if v := r.Var("go", "run"); v != "G" {
		t.Errorf("Var(go, run) = %q", v)
	}
	run(r, Case{Name: "json", Request: Request{Method: "POST", Path: "/x", JSON: map[string]any{"ids": []any{"{{run}}", 1}, "k": "x{{run}}y"}}})
	if got := fj.bodies[len(fj.bodies)-1]; got != `{"ids":["J",1],"k":"xJy"}` {
		t.Errorf("java JSON body = %s", got)
	}
}

func TestRunner_captureErrors(t *testing.T) {
	ok := jsonHandler(200, `{"id":"x"}`)
	r, _, _ := newPair(t, ok, ok)
	res := run(r, Case{Name: "unknown", Request: Request{Path: "/a/{{nope}}"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), `java: unknown variable "nope"`) {
		t.Errorf("report = %s", res)
	}
	res = run(r, Case{Name: "missing", Request: Request{Path: "/a", Capture: map[string]string{"v": "nodes.0"}}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), `java: capture v: no "nodes" in path "nodes.0"`) {
		t.Errorf("report = %s", res)
	}
	for _, c := range []Request{
		{Path: "/a", Capture: map[string]string{"v": "id.0"}},
		{Path: "/a", Capture: map[string]string{"v": "0"}},
	} {
		wantResult(t, run(r, Case{Name: "bad path", Request: c}), ResultFail)
	}
}

// Review Focus 4: a capture from a failed setup response names the server and the status.
func TestRunner_captureFromFailedSetup(t *testing.T) {
	r, _, _ := newPair(t, jsonHandler(200, `{"id":"j"}`), jsonHandler(409, `{"id":"g"}`))
	res := run(r, Case{Name: "f", Setup: []Request{{Method: "POST", Path: "/s", Capture: map[string]string{"id": "id"}}},
		Request: Request{Path: "/x/{{id}}"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), "go: setup POST /s: status 409") {
		t.Errorf("report = %s", res)
	}
	// The main request's capture needs 2xx too.
	res = run(r, Case{Name: "f", Request: Request{Path: "/s", Capture: map[string]string{"id": "id"}}})
	if !strings.Contains(res.String(), "go: capture from GET /s: status 409") {
		t.Errorf("report = %s", res)
	}
}

func TestRunner_transportError(t *testing.T) {
	ok := jsonHandler(200, `{}`)
	r, _, _ := newPair(t, ok, ok)
	r.Go.BaseURL = "http://127.0.0.1:1"
	res := run(r, Case{Name: "down", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), "go: GET /x:") {
		t.Errorf("report = %s", res)
	}
	res = run(r, Case{Name: "bad json", Request: Request{Method: "POST", Path: "/x", JSON: func() {}}})
	wantResult(t, res, ResultFail)
}

func TestRunner_noRedirectFollow(t *testing.T) {
	redirect := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(http.StatusSeeOther)
	}
	r, _, _ := newPair(t, redirect, redirect)
	res := run(r, Case{Name: "r", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultPass)
	if res.Go.Status != 303 || res.Go.Headers["Location"] != "/elsewhere" {
		t.Errorf("go = %+v", res.Go)
	}
}

func TestRunner_bodyTruncated(t *testing.T) {
	big := strings.Repeat("x", maxReportBody+10)
	r, _, _ := newPair(t, textHandler(big), textHandler(big))
	res := run(r, Case{Name: "big", Request: Request{Path: "/x"}})
	wantResult(t, res, ResultPass)
	if len(res.Java.Body) != maxReportBody+len(truncatedMark) || !strings.HasSuffix(res.Java.Body, truncatedMark) {
		t.Errorf("body length %d", len(res.Java.Body))
	}
}

// Java answers many errors with a plain message under Content-Type application/json.
func TestRunner_textBody(t *testing.T) {
	r, _, _ := newPair(t, jsonHandler(404, `run 5b6c1a80-dd5e-11ee-9b0c-0242ac120002 not found`),
		jsonHandler(404, `run 0190f1b2-3c4d-7e8f-9a0b-1c2d3e4f5a6b not found`))
	wantResult(t, run(r, Case{Name: "t", Request: Request{Path: "/x"}}), ResultFail)
	wantResult(t, run(r, Case{Name: "t", Request: Request{Path: "/x"}, Compare: CompareOpts{TextBody: true}}), ResultFail)
	wantResult(t, run(r, Case{Name: "t", Request: Request{Path: "/x"}, Compare: CompareOpts{TextBody: true, Text: TextMaskUUIDs}}), ResultPass)
	// Expectations are compared as text too.
	wantResult(t, run(r, Case{Name: "t", Request: Request{Path: "/x"}, Compare: CompareOpts{TextBody: true, Text: TextMaskUUIDs,
		ExpectDifferent: &Different{Reason: "r", Go: Expect{Status: 404, Body: "run <uuid> not found"}}}}), ResultExpectedDifferent)
}

// An empty body is empty whatever its Content-Type (Java's 204 for a no-op transition says JSON).
func TestRunner_emptyBodyUnderJSON(t *testing.T) {
	r, _, _ := newPair(t, jsonHandler(204, ``), jsonHandler(204, ``))
	wantResult(t, run(r, Case{Name: "e", Request: Request{Path: "/x"}}), ResultPass)
	r, _, _ = newPair(t, jsonHandler(200, ``), jsonHandler(200, `{}`))
	wantResult(t, run(r, Case{Name: "e", Request: Request{Path: "/x"}}), ResultFail)
}

// stateHandler answers {"state": ...} with the states in turn, repeating the last one.
func stateHandler(states ...string) (func(http.ResponseWriter, *http.Request), *int) {
	var mu sync.Mutex
	n := 0
	return func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		s := states[min(n, len(states)-1)]
		n++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, s)
	}, &n
}

func TestRunner_until(t *testing.T) {
	jh, jn := stateHandler(`{"state":"RUNNING"}`, `{"state":"RUNNING"}`, `{"state":"PAUSED"}`)
	gh, gn := stateHandler(`{"state":"PAUSED"}`)
	r, _, _ := newPair(t, jh, gh)
	r.UntilInterval = time.Millisecond
	until := &Until{Path: "state", Values: []string{"PAUSED", "DONE"}, Timeout: time.Second}
	wantResult(t, run(r, Case{Name: "u", Request: Request{Path: "/run", Until: until}}), ResultPass)
	if *jn != 3 || *gn != 1 {
		t.Errorf("requests: java %d, go %d; want 3, 1", *jn, *gn)
	}

	// In a setup request too.
	jh, jn = stateHandler(`{"state":"RUNNING"}`, `{"state":"DONE"}`)
	r, _, _ = newPair(t, jh, gh)
	r.UntilInterval = time.Millisecond
	wantResult(t, run(r, Case{Name: "u", Setup: []Request{{Path: "/run", Until: until}}, Request: Request{Path: "/run"}}), ResultFail)
	if *jn != 3 {
		t.Errorf("java requests %d, want 3 (2 setup, 1 request)", *jn)
	}
}

func TestRunner_untilAnyElement(t *testing.T) {
	jh, jn := stateHandler(`[{"state":"NOT_STARTED"},{"state":"NOT_STARTED"}]`, `[{"state":"NOT_STARTED"},{"state":"RUNNING"}]`)
	r, _, _ := newPair(t, jh, jh)
	r.UntilInterval = time.Millisecond
	res := run(r, Case{Name: "u", Request: Request{Path: "/segments",
		Until: &Until{Path: "*.state", Values: []string{"RUNNING", "DONE"}, Timeout: time.Second}}})
	wantResult(t, res, ResultPass)
	if *jn != 3 { // java: NOT_STARTED, RUNNING; go: RUNNING
		t.Errorf("requests %d, want 3", *jn)
	}
}

func TestRunner_untilTimeout(t *testing.T) {
	jh, _ := stateHandler(`{"state":"RUNNING"}`)
	gh, _ := stateHandler(`{"state":"PAUSED"}`)
	r, _, _ := newPair(t, jh, gh)
	r.UntilInterval = time.Millisecond
	res := run(r, Case{Name: "u", Request: Request{Path: "/run",
		Until: &Until{Path: "state", Values: []string{"PAUSED"}, Timeout: 20 * time.Millisecond}}})
	wantResult(t, res, ResultFail)
	if s := res.String(); !strings.Contains(s, "java") || !strings.Contains(s, `state is "RUNNING"`) || !strings.Contains(s, "PAUSED") {
		t.Errorf("report = %s", s)
	}
	// A path that never exists, or a non-JSON answer, also ends in a timeout naming the problem.
	res = run(r, Case{Name: "u", Request: Request{Path: "/run",
		Until: &Until{Path: "nope", Values: []string{"PAUSED"}, Timeout: 20 * time.Millisecond}}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), `no "nope"`) {
		t.Errorf("report = %s", res)
	}
}

func TestLookupAll(t *testing.T) {
	var tree any
	_ = json.Unmarshal([]byte(`{"a":[{"s":"x"},{"t":1},{"s":"y"}],"m":{"k1":{"s":"z"}},"n":3}`), &tree)
	for path, want := range map[string]string{
		"a.*.s": "x,y", "m.*.s": "z", "n": "3", "a.0": `{"s":"x"}`, "*.0.s": "x",
	} {
		got, err := lookupAll(tree, strings.Split(path, "."))
		if err != nil || strings.Join(got, ",") != want {
			t.Errorf("lookupAll(%s) = %v, %v; want %s", path, got, err, want)
		}
	}
	for _, path := range []string{"n.*", "a.*.s.*", "nope.*"} {
		if got, err := lookupAll(tree, strings.Split(path, ".")); err == nil && len(got) > 0 {
			t.Errorf("lookupAll(%s) = %v, want no value", path, got)
		}
	}
}

func TestRunner_headerExpand(t *testing.T) {
	idHandler := func(id string) func(http.ResponseWriter, *http.Request) {
		return jsonHandler(200, `{"token":"`+id+`"}`)
	}
	r, fj, fg := newPair(t, idHandler("J"), idHandler("G"))
	res := run(r, Case{Name: "cookie",
		Setup:   []Request{{Path: "/t", Capture: map[string]string{"tok": "token"}}},
		Request: Request{Path: "/webui/index.html", NoAuth: true, Header: map[string]string{"Cookie": "jwtToken={{tok}}"}}})
	wantResult(t, res, ResultPass)
	if got := fj.last().Header.Get("Cookie"); got != "jwtToken=J" {
		t.Errorf("java Cookie = %q", got)
	}
	if got := fg.last().Header.Get("Cookie"); got != "jwtToken=G" {
		t.Errorf("go Cookie = %q", got)
	}
	res = run(r, Case{Name: "unknown", Request: Request{Path: "/x", Header: map[string]string{"Cookie": "{{nope}}"}}})
	if res.Result != ResultFail || !strings.Contains(strings.Join(res.Problems, " "), `unknown variable "nope"`) {
		t.Errorf("unknown variable in a header: %s", res)
	}
}

// IgnoreBody compares status and headers only (static UI pages of two different UI builds).
func TestRunner_ignoreBody(t *testing.T) {
	r, _, _ := newPair(t, textHandler("<html>java build"), textHandler("<html>go build"))
	wantResult(t, run(r, Case{Name: "b", Request: Request{Path: "/x"}}), ResultFail)
	wantResult(t, run(r, Case{Name: "b", Request: Request{Path: "/x"}, Compare: CompareOpts{IgnoreBody: true}}), ResultPass)
	r, _, _ = newPair(t, textHandler("same"), jsonHandler(200, `not json`))
	res := run(r, Case{Name: "ct", Request: Request{Path: "/x"}, Compare: CompareOpts{IgnoreBody: true}})
	wantResult(t, res, ResultFail)
	if !strings.Contains(res.String(), "header Content-Type") || strings.Contains(res.String(), "invalid JSON") {
		t.Errorf("report = %s", res)
	}
}
