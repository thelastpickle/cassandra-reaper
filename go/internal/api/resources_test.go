package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// resourceEnv is a server with the REST resources registered on an engine context: in-memory
// storage, enginetest.TestConfig(), a FakeClusterFacade answering zero values (Java's
// mock(ClusterFacade.class)), a fake clock at enginetest.FixedNow and a RepairManager (retry
// delay 10s, one parallel repair, closed at cleanup). Requests go through the
// whole app chain (router, auth, CORS).
type resourceEnv struct {
	server *Server
	app    *service.AppContext
	facade *enginetest.FakeClusterFacade
	clock  *testutil.FakeClock
	store  *storage.Storage // app.Storage, concrete for WithFaults
}

// newResourceServer builds a resourceEnv; each opt may change the Options (e.g. Auth) before New.
func newResourceServer(t *testing.T, opts ...func(*Options)) *resourceEnv {
	t.Helper()
	clock := testutil.NewFakeClock(enginetest.FixedNow)
	store, err := storage.NewStorage("", storage.Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	facade := &enginetest.FakeClusterFacade{}
	app := service.NewAppContext()
	app.Config = enginetest.TestConfig()
	app.Storage = store
	app.ClusterFacade = facade
	app.Clock = clock
	app.RepairManager = service.NewRepairManagerFromContext(app, 10*time.Second, 1, store.RepairRunDao())
	t.Cleanup(app.RepairManager.Close)

	o := Options{Config: testConfig(), Storage: store, App: app, Logger: slog.New(slog.DiscardHandler),
		SchedulingManager: service.NewSchedulingManager(app, store.RepairRunDao())}
	for _, opt := range opts {
		opt(&o)
	}
	s, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return &resourceEnv{server: s, app: app, facade: facade, clock: clock, store: store}
}

// do sends a request with an optional body through the app handler.
func (e *resourceEnv) do(method, target string, body io.Reader, headers ...string) capturedResponse {
	r := httptest.NewRequest(method, target, body)
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	return serve(e.server.AppHandler(), r)
}

func TestServer_resourcesRegisteredOnlyWithAppGoExtra(t *testing.T) {
	s := newTestServer(t, testConfig())
	got := serve(s.AppHandler(), httptest.NewRequest("GET", "/cluster", nil))
	if got.StatusCode != http.StatusNotFound || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("without App: %d %s", got.StatusCode, got.Body)
	}

	e := newResourceServer(t)
	got = e.do("GET", "/cluster", nil)
	if got.StatusCode != http.StatusOK || string(got.Body) != "[]" {
		t.Errorf("with App: %d %s", got.StatusCode, got.Body)
	}
}

func TestServer_resourcesNeedAppFieldsGoExtra(t *testing.T) {
	app := service.NewAppContext() // no storage, config or facade
	if _, err := New(Options{Config: testConfig(), Storage: newTestStorage(t), App: app}); err == nil {
		t.Error("New accepted an AppContext without storage")
	}
}

func TestServer_resourcesRolesGoExtra(t *testing.T) {
	a, err := auth.New(config.AccessControl{
		Enabled:        true,
		SessionTimeout: 10 * time.Minute,
		JWTSecret:      "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm",
		Users: []config.User{
			{Username: "admin", Password: "adminpw", Roles: []string{"operator"}},
			{Username: "reader", Password: "readerpw", Roles: []string{"user"}},
		},
	}, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	e := newResourceServer(t, func(o *Options) { o.Auth = a })
	admin := loginToken(t, e.server, "admin", "adminpw")
	reader := loginToken(t, e.server, "reader", "readerpw")
	h := e.server.AppHandler()

	reads := []string{"/cluster", "/cluster/nope", "/cluster/nope/tables", "/reaper/datacenterAvailability", "/node/tokens/nope/h"}
	for _, path := range reads {
		if got := serve(h, httptest.NewRequest("GET", path, nil)); got.StatusCode != 401 {
			t.Errorf("GET %s without a token: %d", path, got.StatusCode)
		}
		if got := serve(h, withBearer(httptest.NewRequest("GET", path, nil), reader)); got.StatusCode == 401 || got.StatusCode == 403 {
			t.Errorf("GET %s as user: %d", path, got.StatusCode)
		}
	}
	writes := [][2]string{{"POST", "/cluster"}, {"POST", "/cluster/auth"}, {"PUT", "/cluster/x"}, {"PUT", "/cluster/auth/x"}, {"DELETE", "/cluster/x"}}
	for _, mp := range writes {
		if got := serve(h, httptest.NewRequest(mp[0], mp[1], nil)); got.StatusCode != 401 {
			t.Errorf("%s %s without a token: %d", mp[0], mp[1], got.StatusCode)
		}
		got := serve(h, withBearer(httptest.NewRequest(mp[0], mp[1], nil), reader))
		if got.StatusCode != 403 || string(got.Body) != `{"code":403,"message":"User not authorized."}` {
			t.Errorf("%s %s as user: %d %s", mp[0], mp[1], got.StatusCode, got.Body)
		}
		if got := serve(h, withBearer(httptest.NewRequest(mp[0], mp[1], nil), admin)); got.StatusCode == 401 || got.StatusCode == 403 {
			t.Errorf("%s %s as operator: %d", mp[0], mp[1], got.StatusCode)
		}
	}
}
