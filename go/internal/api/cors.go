package api

import (
	"net/http"
	"slices"
	"strings"
)

// The CrossOriginFilter configuration ReaperApplication.run installs when enableCrossOrigin is
// true: allowedOrigins "*", allowedHeaders and allowedMethods as below, the defaults for the rest
// (allowCredentials true, preflightMaxAge 1800, chainPreflight true, no exposed headers).
const (
	corsAllowedMethods = "OPTIONS,GET,PUT,POST,DELETE,HEAD,PATCH"
	corsAllowedHeaders = "X-Requested-With,Content-Type,Accept,Origin,Authorization"
	corsMaxAge         = "1800"
)

var (
	corsMethodList = strings.Split(corsAllowedMethods, ",")
	corsHeaderList = strings.Split(corsAllowedHeaders, ",")
)

// corsMiddleware replicates Jetty's CrossOriginFilter as configured in ReaperApplication.run
// (see testdata/java for the captured behavior):
//   - every response varies on Origin;
//   - a request with an Origin (any: allowed origins are "*") that is not a preflight gets
//     Access-Control-Allow-Origin (the Origin, verbatim) and Access-Control-Allow-Credentials;
//   - a preflight (OPTIONS with Origin and Access-Control-Request-Method) whose method (case
//     sensitive) and headers (case insensitive) are all allowed gets those two plus Max-Age,
//     Allow-Methods and Allow-Headers; any other preflight gets no CORS headers.
//
// Either way the request continues to the router (chainPreflight), which answers OPTIONS
// itself. Headers are set before next runs, so they are on every response, errors included.
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); origin != "" {
			reqMethod, preflight := r.Header["Access-Control-Request-Method"]
			preflight = preflight && r.Method == http.MethodOptions
			switch {
			case !preflight:
				setCORSOrigin(h, origin)
			case corsPreflightAllowed(firstValue(reqMethod), r.Header.Get("Access-Control-Request-Headers")):
				setCORSOrigin(h, origin)
				h.Set("Access-Control-Max-Age", corsMaxAge)
				h.Set("Access-Control-Allow-Methods", corsAllowedMethods)
				h.Set("Access-Control-Allow-Headers", corsAllowedHeaders)
			}
		}
		next.ServeHTTP(w, r)
	})
}

func setCORSOrigin(h http.Header, origin string) {
	h.Set("Access-Control-Allow-Origin", origin)
	h.Set("Access-Control-Allow-Credentials", "true")
}

// corsPreflightAllowed: the method must be in the allowed list exactly (Jetty compares case
// sensitively, so "get" fails); every comma-separated requested header must be in the allowed
// list, ignoring case. No requested headers passes.
func corsPreflightAllowed(method, headers string) bool {
	if !slices.Contains(corsMethodList, method) {
		return false
	}
	for name := range strings.SplitSeq(headers, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if !slices.ContainsFunc(corsHeaderList, func(a string) bool { return strings.EqualFold(a, name) }) {
			return false
		}
	}
	return true
}

func firstValue(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}
