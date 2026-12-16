package api

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

var corsHeaders = []string{
	"Access-Control-Allow-Origin",
	"Access-Control-Allow-Credentials",
	"Access-Control-Max-Age",
	"Access-Control-Allow-Methods",
	"Access-Control-Allow-Headers",
}

const exampleOrigin = "http://example.com"

// corsRequest builds a request the way capture.sh's curl call does.
func corsRequest(method, path string, headers map[string]string) *http.Request {
	r := httptest.NewRequest(method, path, nil)
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	return r
}

func hasVaryOrigin(h http.Header) bool { return slices.Contains(h.Values("Vary"), "Origin") }

func TestCORS_matchesJavaCaptures(t *testing.T) {
	cases := []struct {
		capture string
		req     *http.Request
	}{
		{"preflight-allowed.txt", corsRequest(http.MethodOptions, "/ping", map[string]string{
			"Origin": exampleOrigin, "Access-Control-Request-Method": "PUT",
			"Access-Control-Request-Headers": "content-type, Authorization",
		})},
		{"preflight-bad-header.txt", corsRequest(http.MethodOptions, "/ping", map[string]string{
			"Origin": exampleOrigin, "Access-Control-Request-Method": "PUT",
			"Access-Control-Request-Headers": "X-Foo",
		})},
		{"preflight-bad-method.txt", corsRequest(http.MethodOptions, "/ping", map[string]string{
			"Origin": exampleOrigin, "Access-Control-Request-Method": "get",
		})},
		{"options-origin-no-request-method.txt", corsRequest(http.MethodOptions, "/ping", map[string]string{
			"Origin": exampleOrigin,
		})},
		{"get-origin.txt", corsRequest(http.MethodGet, "/ping", map[string]string{"Origin": exampleOrigin})},
		{"get-no-origin.txt", corsRequest(http.MethodGet, "/ping", nil)},
		{"not-found-origin.txt", corsRequest(http.MethodGet, "/nonexistent", map[string]string{"Origin": exampleOrigin})},
	}
	for _, c := range cases {
		t.Run(c.capture, func(t *testing.T) {
			want := loadJavaCapture(t, c.capture)
			got := serve(corsMiddleware(routed(stubMux())), c.req)
			// The router's OPTIONS body is compared in router_test.go (as a set).
			assertLikeCapture(t, got, capturedResponse{Response: want.Response}, corsHeaders...)
			for _, h := range corsHeaders {
				if _, ok := want.Header[h]; !ok {
					if _, present := got.Header[h]; present {
						t.Errorf("%s present, absent in the capture", h)
					}
				}
			}
			if !hasVaryOrigin(got.Header) {
				t.Errorf("Vary = %q, want Origin", got.Header.Values("Vary"))
			}
		})
	}
}

func TestCORS_nullOriginGoExtra(t *testing.T) {
	got := serve(corsMiddleware(routed(stubMux())), corsRequest(http.MethodOptions, "/ping", map[string]string{
		"Origin": "null", "Access-Control-Request-Method": "GET",
	}))
	if v := got.Header.Get("Access-Control-Allow-Origin"); v != "null" {
		t.Errorf("Access-Control-Allow-Origin = %q, want null", v)
	}
	if v := got.Header.Get("Access-Control-Max-Age"); v != "1800" {
		t.Errorf("Access-Control-Max-Age = %q, want 1800", v)
	}
}

func TestCORS_emptyRequestHeadersAllowedGoExtra(t *testing.T) {
	r := corsRequest(http.MethodOptions, "/ping", map[string]string{
		"Origin": exampleOrigin, "Access-Control-Request-Method": "DELETE",
	})
	r.Header["Access-Control-Request-Headers"] = []string{""}
	got := serve(corsMiddleware(routed(stubMux())), r)
	if v := got.Header.Get("Access-Control-Allow-Methods"); v != corsAllowedMethods {
		t.Errorf("Access-Control-Allow-Methods = %q, want the preflight answer", v)
	}
}

// Review Focus 3: with CORS disabled the app chain has no CORS middleware at all.
func TestCORS_disabledGoExtra(t *testing.T) {
	h := routed(stubMux())
	for _, r := range []*http.Request{
		corsRequest(http.MethodGet, "/ping", map[string]string{"Origin": exampleOrigin}),
		corsRequest(http.MethodOptions, "/ping", map[string]string{
			"Origin": exampleOrigin, "Access-Control-Request-Method": "PUT",
		}),
	} {
		got := serve(h, r)
		if hasVaryOrigin(got.Header) {
			t.Errorf("%s: Vary: Origin present", r.Method)
		}
		for _, name := range corsHeaders {
			if _, ok := got.Header[name]; ok {
				t.Errorf("%s: %s present", r.Method, name)
			}
		}
		if r.Method == http.MethodOptions {
			assertLikeCapture(t, got, capturedResponse{Response: loadJavaCapture(t, "options-no-origin.txt").Response}, "Allow")
		}
	}
}
