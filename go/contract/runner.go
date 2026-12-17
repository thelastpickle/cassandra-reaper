package contract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Origin is sent on every request, so CORS headers are part of each comparison.
const Origin = "http://contract.test"

const (
	maxReportBody = 64 << 10
	truncatedMark = "…[truncated]"
)

// Server is one Reaper under test.
type Server struct {
	Name     string // "java" or "go"
	BaseURL  string // e.g. http://127.0.0.1:32768
	User     string
	Password string
}

// Runner runs cases against Java then Go. Each server keeps its own token and variables.
type Runner struct {
	Java, Go Server
	Client   *http.Client
	// UntilInterval is the pause between two tries of a request with Until (default 500 ms).
	UntilInterval time.Duration

	tokens map[string]string
	vars   map[string]map[string]string
}

// NewRunner returns a runner with a client that does not follow redirects.
func NewRunner(java, gos Server) *Runner {
	return &Runner{
		Java: java, Go: gos,
		Client: &http.Client{
			Timeout:       60 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		UntilInterval: 500 * time.Millisecond,
		tokens:        map[string]string{},
		vars:          map[string]map[string]string{java.Name: {}, gos.Name: {}},
	}
}

// Var returns a variable captured from server's responses.
func (r *Runner) Var(server, name string) string { return r.vars[server][name] }

// response is one raw answer.
type response struct {
	status int
	header http.Header
	body   []byte
}

// Login posts the credentials of each server to /login and keeps the returned JWT.
func (r *Runner) Login(ctx context.Context) error {
	for _, s := range []Server{r.Java, r.Go} {
		req := Request{Method: http.MethodPost, Path: "/login", NoAuth: true, Form: url.Values{
			"username": {s.User}, "password": {s.Password}, "rememberMe": {"false"},
		}}
		resp, err := r.do(ctx, s, req)
		if err != nil {
			return fmt.Errorf("%s: login: %w", s.Name, err)
		}
		if resp.status != http.StatusOK {
			return fmt.Errorf("%s: login: status %d: %s", s.Name, resp.status, resp.body)
		}
		var body struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal(resp.body, &body); err != nil || body.Token == "" {
			return fmt.Errorf("%s: login: no token in %s", s.Name, resp.body)
		}
		r.tokens[s.Name] = body.Token
	}
	return nil
}

// Run runs c against Java, then Go, and compares the answers.
func (r *Runner) Run(ctx context.Context, c Case) CaseResult {
	res := CaseResult{Name: c.Name}
	java, jerr := r.runSide(ctx, r.Java, c)
	gor, gerr := r.runSide(ctx, r.Go, c)
	res.Java, res.Go = side(java, c.Compare), side(gor, c.Compare)
	for _, err := range []error{jerr, gerr} {
		if err != nil {
			res.Problems = append(res.Problems, err.Error())
		}
	}
	if len(res.Problems) > 0 {
		res.Result = ResultFail
		return res
	}
	if d := c.Compare.ExpectDifferent; d != nil {
		res.Reason = d.Reason
		res.Problems = checkExpect(gor, d.Go, c.Compare)
		res.Result = ResultExpectedDifferent
	} else {
		res.Problems, res.Diff = compare(java, gor, c.Compare)
		res.Result = ResultPass
	}
	if len(res.Problems) > 0 {
		res.Result = ResultFail
	}
	return res
}

func side(resp *response, opts CompareOpts) Side {
	if resp == nil {
		return Side{}
	}
	body := string(resp.body)
	if len(body) > maxReportBody {
		body = body[:maxReportBody] + truncatedMark
	}
	return Side{Status: resp.status, Headers: NormalizeHeaders(resp.header, opts.Headers), Body: body}
}

// runSide runs the setup requests and the request of c against s.
func (r *Runner) runSide(ctx context.Context, s Server, c Case) (*response, error) {
	for _, req := range c.Setup {
		resp, err := r.sendUntil(ctx, s, req)
		if err != nil {
			return nil, err
		}
		if resp.status >= 400 {
			return nil, fmt.Errorf("%s: setup %s: status %d: %s", s.Name, describe(req), resp.status, resp.body)
		}
		if err := r.capture(s, req, resp); err != nil {
			return nil, err
		}
	}
	resp, err := r.sendUntil(ctx, s, c.Request)
	if err != nil {
		return nil, err
	}
	return resp, r.capture(s, c.Request, resp)
}

func describe(req Request) string {
	m := req.Method
	if m == "" {
		m = http.MethodGet
	}
	return m + " " + req.Path
}

// sendUntil sends req once, or, with req.Until, until the answer meets the condition.
func (r *Runner) sendUntil(ctx context.Context, s Server, req Request) (*response, error) {
	u := req.Until
	if u == nil {
		return r.send(ctx, s, req)
	}
	deadline := time.Now().Add(u.Timeout)
	for {
		resp, err := r.send(ctx, s, req)
		if err != nil {
			return nil, err
		}
		why := untilUnmet(resp, u)
		if why == "" {
			return resp, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("%s: %s: not one of %v after %s: %s", s.Name, describe(req), u.Values, u.Timeout, why)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(r.UntilInterval):
		}
	}
}

// untilUnmet says why resp does not meet u, or "" when it does.
func untilUnmet(resp *response, u *Until) string {
	dec := json.NewDecoder(bytes.NewReader(resp.body))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return fmt.Sprintf("status %d, not JSON: %v", resp.status, err)
	}
	got, err := lookupAll(tree, strings.Split(u.Path, "."))
	if err != nil {
		return err.Error()
	}
	for _, g := range got {
		if slices.Contains(u.Values, g) {
			return ""
		}
	}
	return fmt.Sprintf("%s is %s", u.Path, quoteAll(got))
}

func quoteAll(vs []string) string {
	q := make([]string, len(vs))
	for i, v := range vs {
		q[i] = strconv.Quote(v)
	}
	return strings.Join(q, ", ")
}

// lookupAll is lookup with "*" parts matching every element; it returns every value found.
func lookupAll(tree any, parts []string) ([]string, error) {
	for i, part := range parts {
		if part != "*" {
			continue
		}
		prefix := strings.Join(parts[:i], ".")
		cur := tree
		if prefix != "" {
			var err error
			if cur, err = lookupValue(tree, prefix); err != nil {
				return nil, err
			}
		}
		var elems []any
		switch t := cur.(type) {
		case []any:
			elems = t
		case map[string]any:
			for _, e := range t {
				elems = append(elems, e)
			}
		default:
			return nil, fmt.Errorf("no \"*\" in path %q: not an object or array", strings.Join(parts, "."))
		}
		var out []string
		for _, e := range elems {
			// An element without the rest of the path does not match; it is not an error.
			if vs, err := lookupAll(e, parts[i+1:]); err == nil {
				out = append(out, vs...)
			}
		}
		return out, nil
	}
	if len(parts) == 0 {
		return []string{render(tree)}, nil
	}
	v, err := lookup(tree, strings.Join(parts, "."))
	if err != nil {
		return nil, err
	}
	return []string{v}, nil
}

// send expands the variables of req for s and sends it.
func (r *Runner) send(ctx context.Context, s Server, req Request) (*response, error) {
	exp, err := r.expand(s.Name, req)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", s.Name, err)
	}
	resp, err := r.do(ctx, s, exp)
	if err != nil {
		return nil, fmt.Errorf("%s: %s: %w", s.Name, describe(req), err)
	}
	return resp, nil
}

func (r *Runner) do(ctx context.Context, s Server, req Request) (*response, error) {
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	u := strings.TrimSuffix(s.BaseURL, "/") + req.Path
	if len(req.Query) > 0 {
		u += "?" + req.Query.Encode()
	}
	var body io.Reader
	contentType := ""
	switch {
	case req.Form != nil:
		body, contentType = strings.NewReader(req.Form.Encode()), "application/x-www-form-urlencoded"
	case req.JSON != nil:
		b, err := json.Marshal(req.JSON)
		if err != nil {
			return nil, err
		}
		body, contentType = bytes.NewReader(b), "application/json"
	}
	hreq, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		hreq.Header.Set("Content-Type", contentType)
	}
	hreq.Header.Set("Origin", Origin)
	if !req.NoAuth {
		hreq.Header.Set("Authorization", "Bearer "+r.tokens[s.Name])
	}
	for k, v := range req.Header {
		hreq.Header.Set(k, v)
	}
	hresp, err := r.Client.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer hresp.Body.Close()
	b, err := io.ReadAll(hresp.Body)
	if err != nil {
		return nil, err
	}
	return &response{status: hresp.StatusCode, header: hresp.Header, body: b}, nil
}

var varRE = regexp.MustCompile(`\{\{([A-Za-z0-9_.-]+)\}\}`)

func (r *Runner) expandString(server, s string) (string, error) {
	var missing string
	out := varRE.ReplaceAllStringFunc(s, func(m string) string {
		name := varRE.FindStringSubmatch(m)[1]
		v, ok := r.vars[server][name]
		if !ok && missing == "" {
			missing = name
		}
		return v
	})
	if missing != "" {
		return "", fmt.Errorf("unknown variable %q", missing)
	}
	return out, nil
}

func (r *Runner) expandValues(server string, in url.Values) (url.Values, error) {
	if in == nil {
		return nil, nil
	}
	out := url.Values{}
	for k, vs := range in {
		for _, v := range vs {
			e, err := r.expandString(server, v)
			if err != nil {
				return nil, err
			}
			out.Add(k, e)
		}
	}
	return out, nil
}

func (r *Runner) expandAny(server string, v any) (any, error) {
	switch t := v.(type) {
	case string:
		return r.expandString(server, t)
	case map[string]any:
		for k, e := range t {
			x, err := r.expandAny(server, e)
			if err != nil {
				return nil, err
			}
			t[k] = x
		}
	case []any:
		for i, e := range t {
			x, err := r.expandAny(server, e)
			if err != nil {
				return nil, err
			}
			t[i] = x
		}
	}
	return v, nil
}

// expand returns a copy of req with {{vars}} replaced by server's values.
func (r *Runner) expand(server string, req Request) (Request, error) {
	var err error
	if req.Path, err = r.expandString(server, req.Path); err != nil {
		return req, err
	}
	if req.Query, err = r.expandValues(server, req.Query); err != nil {
		return req, err
	}
	if req.Form, err = r.expandValues(server, req.Form); err != nil {
		return req, err
	}
	if req.Header != nil {
		h := make(map[string]string, len(req.Header))
		for k, v := range req.Header {
			if h[k], err = r.expandString(server, v); err != nil {
				return req, err
			}
		}
		req.Header = h
	}
	if req.JSON != nil {
		// Round-trip through JSON so structs and maps alike become a tree we can walk (and the
		// caller's value is not modified).
		b, err := json.Marshal(req.JSON)
		if err != nil {
			return req, fmt.Errorf("request JSON: %w", err)
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		var tree any
		if err := dec.Decode(&tree); err != nil {
			return req, err
		}
		if req.JSON, err = r.expandAny(server, tree); err != nil {
			return req, err
		}
	}
	return req, nil
}

// capture stores the values req.Capture names from resp, which must be 2xx.
func (r *Runner) capture(s Server, req Request, resp *response) error {
	if len(req.Capture) == 0 {
		return nil
	}
	if resp.status < 200 || resp.status > 299 {
		return fmt.Errorf("%s: capture from %s: status %d: %s", s.Name, describe(req), resp.status, resp.body)
	}
	dec := json.NewDecoder(bytes.NewReader(resp.body))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return fmt.Errorf("%s: capture from %s: invalid JSON: %w", s.Name, describe(req), err)
	}
	for name, path := range req.Capture {
		v, err := lookup(tree, path)
		if err != nil {
			return fmt.Errorf("%s: capture %s: %w", s.Name, name, err)
		}
		r.vars[s.Name][name] = v
	}
	return nil
}

// lookup follows a dotted path (object keys and array indexes) and renders the value as text.
func lookup(tree any, path string) (string, error) {
	v, err := lookupValue(tree, path)
	if err != nil {
		return "", err
	}
	return render(v), nil
}

// lookupValue follows a dotted path (object keys and array indexes).
func lookupValue(tree any, path string) (any, error) {
	cur := tree
	for _, part := range strings.Split(path, ".") {
		switch t := cur.(type) {
		case map[string]any:
			v, ok := t[part]
			if !ok {
				return nil, fmt.Errorf("no %q in path %q", part, path)
			}
			cur = v
		case []any:
			i, err := strconv.Atoi(part)
			if err != nil || i < 0 || i >= len(t) {
				return nil, fmt.Errorf("no index %q in path %q (array of %d)", part, path, len(t))
			}
			cur = t[i]
		default:
			return nil, fmt.Errorf("no %q in path %q: not an object or array", part, path)
		}
	}
	return cur, nil
}

// render is a looked-up value as text: strings unquoted, numbers as written, the rest as JSON.
func render(cur any) string {
	switch t := cur.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	default:
		b, _ := json.Marshal(t)
		return string(b)
	}
}

// normBody returns the comparable form of a body: canonical JSON when the Content-Type says
// JSON (an error if it is not), the text otherwise.
func normBody(resp *response, opts CompareOpts) (string, error) {
	if len(resp.body) > 0 && !opts.TextBody && isJSON(resp.header.Get("Content-Type")) {
		v, err := NormalizeJSON(resp.body, opts)
		if err != nil {
			return "", err
		}
		return Canonical(v), nil
	}
	if opts.Text == TextMaskUUIDs {
		return MaskUUIDs(string(resp.body)), nil
	}
	return string(resp.body), nil
}

func compare(java, gor *response, opts CompareOpts) (problems []string, diff string) {
	if java.status != gor.status {
		problems = append(problems, fmt.Sprintf("status: java %d, go %d", java.status, gor.status))
	}
	if opts.StatusOnly {
		return problems, ""
	}
	jh, gh := NormalizeHeaders(java.header, opts.Headers), NormalizeHeaders(gor.header, opts.Headers)
	for _, name := range unionKeys(jh, gh) {
		if jh[name] != gh[name] {
			problems = append(problems, fmt.Sprintf("header %s: java %q, go %q", name, jh[name], gh[name]))
		}
	}
	if opts.IgnoreBody {
		return problems, ""
	}
	jb, jerr := normBody(java, opts)
	gb, gerr := normBody(gor, opts)
	if jerr != nil {
		problems = append(problems, fmt.Sprintf("java: %v; raw body: %s", jerr, java.body))
		jb = string(java.body)
	}
	if gerr != nil {
		problems = append(problems, fmt.Sprintf("go: %v; raw body: %s", gerr, gor.body))
		gb = string(gor.body)
	}
	if diff = UnifiedDiff(jb, gb, "java", "go"); diff != "" && jerr == nil && gerr == nil {
		problems = append(problems, "body differs")
	}
	return problems, diff
}

func checkExpect(gor *response, want Expect, opts CompareOpts) []string {
	var problems []string
	if want.Status != 0 && gor.status != want.Status {
		problems = append(problems, fmt.Sprintf("go status %d, expected %d", gor.status, want.Status))
	}
	if want.Body == "" {
		return problems
	}
	got, err := normBody(gor, opts)
	if err != nil {
		return append(problems, fmt.Sprintf("go: %v; raw body: %s", err, gor.body))
	}
	exp := want.Body
	if !opts.TextBody && isJSON(gor.header.Get("Content-Type")) {
		v, err := NormalizeJSON([]byte(want.Body), opts)
		if err != nil {
			return append(problems, fmt.Sprintf("expected body: %v", err))
		}
		exp = Canonical(v)
	}
	if got != exp {
		problems = append(problems, "go body differs from the expected one:\n"+UnifiedDiff(exp, got, "expected", "go"))
	}
	return problems
}

func unionKeys(a, b map[string]string) []string {
	seen := map[string]bool{}
	var keys []string
	for _, m := range []map[string]string{a, b} {
		for k := range m {
			if !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
	}
	sort.Strings(keys)
	return keys
}
