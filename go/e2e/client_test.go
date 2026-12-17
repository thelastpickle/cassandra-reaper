package e2e

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /login", func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("username") != "admin" || r.FormValue("password") != "secret" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"username":"admin","token":"tok"}`))
	})
	mux.HandleFunc("GET /repair_run/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"id":"` + r.PathValue("id") + `","state":"` + r.URL.Query().Get("s") + `"}`))
	})
	mux.HandleFunc("PUT /broken", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusConflict)
	})
	mux.HandleFunc("GET /notjson", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestClient(t *testing.T) {
	srv := newTestServer(t)
	ctx := context.Background()
	c := NewClient(srv.URL)
	if err := c.Login(ctx, "admin", "wrong"); err == nil {
		t.Fatal("Login with a wrong password: want an error")
	}
	if err := c.Login(ctx, "admin", "secret"); err != nil {
		t.Fatal(err)
	}
	var run struct{ ID, State string }
	if err := c.Call(ctx, http.MethodGet, "/repair_run/r1", url.Values{"s": {"DONE"}}, &run); err != nil {
		t.Fatal(err)
	}
	if run.ID != "r1" || run.State != "DONE" {
		t.Errorf("run = %+v", run)
	}
	if err := c.Call(ctx, http.MethodGet, "/repair_run/r1", nil, nil); err != nil {
		t.Errorf("Call without out: %v", err)
	}
	err := c.Call(ctx, http.MethodPut, "/broken", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "409") || !strings.Contains(err.Error(), "nope") {
		t.Errorf("Call on a 409 = %v, want the status and body", err)
	}
	if err := c.Call(ctx, http.MethodGet, "/notjson", nil, &run); err == nil {
		t.Error("Call on a bad body: want an error")
	}
	status, body, err := c.Do(ctx, http.MethodPut, "/broken", nil)
	if err != nil || status != http.StatusConflict || !strings.Contains(string(body), "nope") {
		t.Errorf("Do = %d, %q, %v", status, body, err)
	}
}

func TestClient_unreachable(t *testing.T) {
	c := NewClient("http://127.0.0.1:1")
	if err := c.Login(context.Background(), "a", "b"); err == nil {
		t.Error("Login on a closed port: want an error")
	}
	if _, _, err := c.Do(context.Background(), http.MethodGet, "/", nil); err == nil {
		t.Error("Do on a closed port: want an error")
	}
}

// An expired token (401) is renewed once with the stored credentials.
func TestClient_reloginOn401(t *testing.T) {
	logins := 0
	mux := http.NewServeMux()
	mux.HandleFunc("POST /login", func(w http.ResponseWriter, r *http.Request) {
		logins++
		_, _ = w.Write([]byte(`{"token":"tok` + string(rune('0'+logins)) + `"}`))
	})
	mux.HandleFunc("GET /x", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok2" {
			http.Error(w, "expired", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := NewClient(srv.URL)
	if err := c.Login(context.Background(), "admin", "admin"); err != nil {
		t.Fatal(err)
	}
	if err := c.Call(context.Background(), http.MethodGet, "/x", nil, nil); err != nil || logins != 2 {
		t.Fatalf("Call = %v after %d logins, want success after a second login", err, logins)
	}
}
