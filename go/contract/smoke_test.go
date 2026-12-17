//go:build contract

package contract

import (
	"net/http"
	"net/url"
	"testing"
)

// TestSmoke proves the harness on a fresh pair of servers (no cluster registered yet).
func TestSmoke(t *testing.T) {
	runCases(t, []Case{
		{Name: "ping", Request: Request{Method: http.MethodHead, Path: "/ping", NoAuth: true}},
		{Name: "login", Request: Request{Method: http.MethodPost, Path: "/login", NoAuth: true,
			Form: url.Values{"username": {"admin"}, "password": {"admin"}, "rememberMe": {"false"}}}},
		{Name: "cluster-list-empty", Request: Request{Path: "/cluster"}},
		{Name: "cluster-list-no-auth", Request: Request{Path: "/cluster", NoAuth: true}},
		{Name: "snapshot-dropped", Request: Request{Path: "/snapshot/x"},
			Compare: CompareOpts{ExpectDifferent: Dropped("snapshots")}},
	})
}
