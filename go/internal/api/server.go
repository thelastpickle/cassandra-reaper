package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/tlsstore"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
	"github.com/thelastpickle/cassandra-reaper/go/internal/webui"
)

// jettyConnectorLogger is Jetty 12.1's logger of "Started <connector>" (AbstractConnector).
const jettyConnectorLogger = "org.eclipse.jetty.server.AbstractConnector"

// jettyServerLogger is Jetty's Server logger: the server's own lines and, in Go, net/http's
// error log ("http: TLS handshake error", "http: Accept error").
const jettyServerLogger = "org.eclipse.jetty.server.Server"

// Timeouts of both servers.
const (
	readHeaderTimeout = 10 * time.Second
	readTimeout       = 60 * time.Second
	writeTimeout      = 5 * time.Minute  // cluster registration and run creation call nodes synchronously
	idleTimeout       = 30 * time.Second // Jetty's default idle timeout
)

// Options configure New.
type Options struct {
	Config  *config.Config // Server and EnableCrossOrigin are read
	Storage HealthStorage
	Clock   Clock // nil → wall clock
	// Logger is the root logger, without a logger name: the server names each part's records
	// after its Java class (logging.Named). nil → slog.Default() as it is when New is called.
	Logger *slog.Logger
	Auth   *auth.Auth // nil → access control off: no POST /login, every route open
	// Metrics serves GET /prometheusMetrics on the admin server (metrics.Handler); nil → no
	// such route. Java: ReaperApplication.run's MetricsServlet.
	Metrics http.Handler
	// App is the engine the REST resources (cluster, repair run, repair schedule…) serve; nil →
	// no resource is registered. Its Config, Storage, ClusterFacade and Clock must be set.
	App *service.AppContext
	// SchedulingManager pauses and resumes schedules for PUT /repair_schedule/{id}
	// (Java: AppContext.schedulingManager); nil → that PUT answers Dropwizard's 500.
	SchedulingManager *service.SchedulingManager
	// Version is shown by the web UI (index.html meta tag); "" → unknown.
	Version string
}

// Server holds the app server (the REST API, optionally HTTPS) and the admin server (health
// and ping, plain HTTP), as Dropwizard's application and admin connectors.
type Server struct {
	cfg         config.Server
	corsEnabled bool         // Java: RequestUtils.isCorsEnabled
	root        *slog.Logger // Options.Logger: unnamed, may be nil (logging.Named resolves it)
	connectors  *slog.Logger // "Started <connector>"
	jetty       *slog.Logger // the server's own lines
	exceptions  *slog.Logger // LoggingExceptionMapper
	health      *HealthCheck
	auth        *auth.Auth // nil: access control off

	appMux, adminMux *http.ServeMux
	appHandler       http.Handler
	adminHandler     http.Handler
	tlsConfig        *tls.Config // nil: plain HTTP

	app, admin *http.Server

	mu                sync.Mutex // guards the addresses Start sets
	appAddr, adminAdr net.Addr
}

// New builds the server. It loads the TLS stores when server TLS is enabled; their errors name
// the path. Nothing is bound until Start.
func New(opts Options) (*Server, error) {
	if opts.Config == nil {
		return nil, errors.New("api: Options.Config is nil")
	}
	if opts.Storage == nil {
		return nil, errors.New("api: Options.Storage is nil")
	}
	clock := opts.Clock
	if clock == nil {
		clock = wallClock{}
	}
	root := opts.Logger
	s := &Server{
		cfg:         opts.Config.Server,
		corsEnabled: opts.Config.EnableCrossOrigin,
		root:        root,
		connectors:  logging.Named(root, jettyConnectorLogger),
		jetty:       logging.Named(root, jettyServerLogger),
		exceptions:  logging.Named(root, loggingExceptionMapperLogger),
		health:      NewHealthCheck(opts.Storage, clock),
		auth:        opts.Auth,
		appMux:      http.NewServeMux(),
		adminMux:    http.NewServeMux(),
	}
	if s.cfg.TLS.Enabled {
		tc, err := serverTLSConfig(s.cfg.TLS)
		if err != nil {
			return nil, err
		}
		s.tlsConfig = tc
	}

	s.appMux.Handle("GET /ping", pingHandler(s.health, logging.Named(root, pingResourceLogger)))
	if s.auth != nil {
		// Java registers AuthLoginResource only with access control on. /login takes no
		// credentials: an Authorization header is ignored.
		s.appMux.Handle("POST /login", s.auth.LoginHandler())
	}
	// The web UI, as Java's AssetsBundle at /webui: both /webui and the /webui/ subtree serve it
	// (no redirect between them), behind the UI guard when access control is on.
	ui := s.auth.WebuiFilter(webui.Handler(opts.Version))
	s.appMux.Handle("GET /webui", ui)
	s.appMux.Handle("GET /webui/", ui)
	// Go only: the features this server lacks (RGO-42). Open, it reveals nothing. Java has no
	// such route. Kept for API compatibility; the bundled UI no longer calls it.
	s.appMux.Handle("GET /reaper/features", featuresHandler())
	if opts.App != nil {
		if err := registerResources(s, opts.App, opts.SchedulingManager); err != nil {
			return nil, err
		}
	}
	registerAdmin(s.adminMux, s.health, clock)
	if opts.Metrics != nil {
		s.adminMux.Handle("GET /prometheusMetrics", opts.Metrics)
	}

	// App chain: logging → recover → CORS (when enabled) → path normalisation → router.
	var app http.Handler = normalisePath(s.appMux, newRouter(s.appMux))
	if s.corsEnabled {
		app = corsMiddleware(app)
	}
	requests := logging.Named(root, requestLogger)
	s.appHandler = loggingMiddleware(requests, recoverMiddleware(s.exceptions, app))
	// Admin chain: logging → recover → mux.
	s.adminHandler = loggingMiddleware(requests, recoverMiddleware(s.exceptions, s.adminMux))

	s.app = newHTTPServer(s.appHandler, s.jetty)
	s.admin = newHTTPServer(s.adminHandler, s.jetty)
	return s, nil
}

// newHTTPServer builds a server for h whose net/http error log ("http: TLS handshake error")
// goes to errorLog at WARN; errorLog is named already.
func newHTTPServer(h http.Handler, errorLog *slog.Logger) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(errorLog.Handler(), slog.LevelWarn),
	}
}

// serverTLSConfig is the https connector configure-server.sh writes: the keystore's key, the
// truststore's certificates as client CAs, needClientAuth as RequireAndVerifyClientCert.
//
// Deviation: disableSniHostCheck has nothing to disable. With it false, Jetty rejects a request
// whose Host/SNI does not match the certificate; Go has no such check and accepts it.
func serverTLSConfig(c config.ServerTLS) (*tls.Config, error) {
	ks, err := tlsstore.LoadStore(c.KeystorePath, config.ServerTLSPassword)
	if err != nil {
		return nil, err
	}
	if len(ks.Certificates) == 0 {
		return nil, fmt.Errorf("no private key in %s", c.KeystorePath)
	}
	tc := &tls.Config{
		Certificates: ks.Certificates,
		MinVersion:   tls.VersionTLS12,
		ClientAuth:   tls.NoClientCert,
	}
	if c.TruststorePath != "" {
		ts, err := tlsstore.LoadStore(c.TruststorePath, config.ServerTLSPassword)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		for _, cert := range ts.Trusted {
			pool.AddCert(cert)
		}
		tc.ClientCAs = pool
	}
	if c.ClientAuth {
		tc.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tc, nil
}

// HandleApp registers h on the app server for a Go 1.22 pattern such as
// "GET /cluster/{name}". The route gets the whole app chain.
func (s *Server) HandleApp(pattern string, h http.Handler) { s.appMux.Handle(pattern, h) }

// HandleAdmin registers h on the admin server.
func (s *Server) HandleAdmin(pattern string, h http.Handler) { s.adminMux.Handle(pattern, h) }

// AppHandler is the app server's full handler chain.
func (s *Server) AppHandler() http.Handler { return s.appHandler }

// AdminHandler is the admin server's full handler chain.
func (s *Server) AdminHandler() http.Handler { return s.adminHandler }

// Auth is access control, nil when it is off. Endpoint handlers wrap themselves with it:
// s.HandleApp("GET /cluster", s.Auth().RolesAllowed("user", "operator")(h)); on nil the
// wrapper lets everything through.
func (s *Server) Auth() *auth.Auth { return s.auth }

// HealthCheck is the health check /ping and /healthcheck read.
func (s *Server) HealthCheck() *HealthCheck { return s.health }

// Start binds both listeners, then serves each in a goroutine. If a bind fails, the other
// listener is closed and the error names the address.
func (s *Server) Start() error {
	appAddr := net.JoinHostPort(s.cfg.App.BindHost, strconv.Itoa(s.cfg.App.Port))
	adminAddr := net.JoinHostPort(s.cfg.Admin.BindHost, strconv.Itoa(s.cfg.Admin.Port))
	appLn, err := net.Listen("tcp", appAddr) //nolint:noctx // Start has no ctx, and Listen's would only bound resolving the bind address
	if err != nil {
		return fmt.Errorf("listen on %s: %w", appAddr, err)
	}
	s.mu.Lock()
	s.appAddr = appLn.Addr()
	s.mu.Unlock()
	adminLn, err := net.Listen("tcp", adminAddr) //nolint:noctx // Start has no ctx, and Listen's would only bound resolving the bind address
	if err != nil {
		_ = appLn.Close()
		return fmt.Errorf("listen on %s: %w", adminAddr, err)
	}
	s.mu.Lock()
	s.adminAdr = adminLn.Addr()
	s.mu.Unlock()

	scheme := "http"
	if s.tlsConfig != nil {
		appLn = tls.NewListener(appLn, s.tlsConfig)
		scheme = "https"
	}
	s.connectors.Info("Started application connector", "scheme", scheme, "address", appLn.Addr().String())
	s.connectors.Info("Started admin connector", "scheme", "http", "address", adminLn.Addr().String())
	go s.serve(s.app, appLn, "application")
	go s.serve(s.admin, adminLn, "admin")
	return nil
}

func (s *Server) serve(srv *http.Server, ln net.Listener, name string) {
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		s.jetty.Error("HTTP server stopped", "connector", name, "error", err)
	}
}

// AppAddr is the app listener's address once Start has bound it (nil before).
func (s *Server) AppAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appAddr
}

// AdminAddr is the admin listener's address once Start has bound it (nil before).
func (s *Server) AdminAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.adminAdr
}

// Shutdown stops both servers gracefully: listeners close at once, in-flight requests finish
// until ctx ends.
func (s *Server) Shutdown(ctx context.Context) error {
	var wg sync.WaitGroup
	var appErr, adminErr error
	wg.Go(func() { appErr = s.app.Shutdown(ctx) })
	wg.Go(func() { adminErr = s.admin.Shutdown(ctx) })
	wg.Wait()
	return errors.Join(appErr, adminErr)
}
