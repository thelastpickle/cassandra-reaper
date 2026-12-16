package api

import (
	"bytes"
	"net/http"
	"strings"
)

// normalisePath makes the app's paths match the way Jersey on Jetty matches them:
//   - a %2F in the path is rejected with 400, as Jetty rejects it ("Ambiguous URI path
//     separator");
//   - an empty segment (//) is rejected with 400 ("Ambiguous URI empty segment");
//   - one trailing slash is ignored: /cluster/ matches like /cluster. A path the mux matches as
//     is (a subtree pattern such as "/webui/") keeps its slash, so the mux's own /x → /x/
//     redirect cannot loop.
//
// Deviation: Jetty answers both 400s with an HTML page; Go sends the JSON error shape.
func normalisePath(mux *http.ServeMux, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		escaped := r.URL.EscapedPath()
		if strings.Contains(strings.ToLower(escaped), "%2f") {
			writeError(w, http.StatusBadRequest, "Ambiguous URI path separator")
			return
		}
		if strings.Contains(escaped, "//") {
			writeError(w, http.StatusBadRequest, "Ambiguous URI empty segment")
			return
		}
		if len(escaped) > 1 && strings.HasSuffix(escaped, "/") {
			if _, pattern := mux.Handler(r); pattern == "" {
				r2 := new(http.Request)
				*r2 = *r
				u := *r.URL
				u.Path = strings.TrimSuffix(u.Path, "/")
				if u.RawPath != "" {
					u.RawPath = strings.TrimSuffix(u.RawPath, "/")
				}
				r2.URL = &u
				r = r2
			}
		}
		next.ServeHTTP(w, r)
	})
}

// newRouter serves mux and rewrites the mux's own answers for unmatched requests into Jersey's:
//   - no route: the JSON 404 {"code":404,"message":"HTTP 404 Not Found"};
//   - the path matches but not the method: the JSON 405 with an Allow header that includes
//     OPTIONS;
//   - OPTIONS on a path that matches: 200 text/plain, Allow "HEAD,GET,OPTIONS" and body
//     "HEAD, GET, OPTIONS", like Jersey's automatic OPTIONS response.
//
// Responses of matched handlers, including their own 404s, pass through untouched.
// Deviation: Allow lists the mux's methods, then OPTIONS; Jersey's order is its own.
func newRouter(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r) // sets the path values; mux.Handler alone does not
			return
		}
		cw := &captureWriter{header: http.Header{}}
		mux.ServeHTTP(cw, r)
		switch cw.status {
		case http.StatusNotFound:
			writeStatusError(w, http.StatusNotFound)
		case http.StatusMethodNotAllowed:
			methods := allowedMethods(cw.header.Get("Allow"))
			w.Header().Set("Allow", strings.Join(methods, ","))
			if r.Method == http.MethodOptions {
				writeText(w, http.StatusOK, "text/plain", strings.Join(methods, ", "))
				return
			}
			writeStatusError(w, http.StatusMethodNotAllowed)
		default: // e.g. the mux's 301 for an unclean path
			for k, v := range cw.header {
				w.Header()[k] = v
			}
			w.WriteHeader(cw.status)
			_, _ = w.Write(cw.body.Bytes())
		}
	})
}

// allowedMethods parses the mux's Allow header ("GET, HEAD") and appends OPTIONS.
func allowedMethods(allow string) []string {
	var out []string
	for m := range strings.SplitSeq(allow, ",") {
		if m = strings.TrimSpace(m); m != "" && m != http.MethodOptions {
			out = append(out, m)
		}
	}
	return append(out, http.MethodOptions)
}

// captureWriter buffers the mux's answer for an unmatched request so the router can rewrite it.
type captureWriter struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (c *captureWriter) Header() http.Header { return c.header }

func (c *captureWriter) WriteHeader(status int) {
	if c.status == 0 {
		c.status = status
	}
}

func (c *captureWriter) Write(b []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	return c.body.Write(b)
}
