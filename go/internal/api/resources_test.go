package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// resourceEnv is a server with the REST resources registered on an engine context: in-memory
// storage, enginetest.TestConfig(), a FakeClusterFacade answering zero values (Java's
// mock(ClusterFacade.class)) and a fake clock at enginetest.FixedNow. Requests go through the
// whole app chain (router, auth, CORS).
type resourceEnv struct {
	server *Server
	app    *service.AppContext
	facade *enginetest.FakeClusterFacade
	clock  *testutil.FakeClock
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

	o := Options{Config: testConfig(), Storage: store, App: app, Logger: slog.New(slog.DiscardHandler)}
	for _, opt := range opts {
		opt(&o)
	}
	s, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return &resourceEnv{server: s, app: app, facade: facade, clock: clock}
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
