package api

import (
	"bufio"
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// capturedResponse is a Java capture or a Go response with its body read into memory.
type capturedResponse struct {
	*http.Response
	Body []byte
}

// loadJavaCapture reads testdata/java/<name>, a `curl -si` capture of the Java server.
func loadJavaCapture(t *testing.T, name string) capturedResponse {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "java", name))
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(data)), nil)
	if err != nil {
		t.Fatalf("parse capture %s: %v", name, err)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read capture body %s: %v", name, err)
	}
	return capturedResponse{Response: resp, Body: body}
}

// serve runs h on r and returns the recorded response.
func serve(h http.Handler, r *http.Request) capturedResponse {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	resp := rec.Result()
	body, _ := io.ReadAll(resp.Body)
	return capturedResponse{Response: resp, Body: body}
}

// methodSet splits a method list on commas and trims spaces, sorted.
func methodSet(s string) []string {
	var out []string
	for m := range strings.SplitSeq(s, ",") {
		if m = strings.TrimSpace(m); m != "" {
			out = append(out, m)
		}
	}
	slices.Sort(out)
	return out
}

// assertLikeCapture checks that got has want's status, each named header (Allow compared as a
// set of methods; absent in want means absent in got) and, when want has a body, the same body.
func assertLikeCapture(t *testing.T, got, want capturedResponse, headers ...string) {
	t.Helper()
	if got.StatusCode != want.StatusCode {
		t.Errorf("status = %d, want %d", got.StatusCode, want.StatusCode)
	}
	for _, h := range headers {
		g, w := got.Header.Get(h), want.Header.Get(h)
		if http.CanonicalHeaderKey(h) == "Allow" {
			if !slices.Equal(methodSet(g), methodSet(w)) {
				t.Errorf("Allow = %q, want the methods of %q", g, w)
			}
			continue
		}
		if g != w {
			t.Errorf("%s = %q, want %q", h, g, w)
		}
	}
	if len(want.Body) > 0 && !bytes.Equal(got.Body, want.Body) {
		t.Errorf("body = %q, want %q", got.Body, want.Body)
	}
}
