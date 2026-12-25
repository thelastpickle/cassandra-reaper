package api

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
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
	// RequestLog writes a line per answered request of every connector, application and admin
	// (Dropwizard's request log, set on the Jetty server); nil → none. Its times come from Clock.
	RequestLog *logging.RequestLog
}

// Server holds the app server (the REST API) and the admin server (health and ping), each
// serving every connector of its list (Dropwizard's applicationConnectors and adminConnectors),
// plain HTTP or HTTPS.
type Server struct {
	corsEnabled bool         // Java: RequestUtils.isCorsEnabled
	root        *slog.Logger // Options.Logger: unnamed, may be nil (logging.Named resolves it)
	started     *slog.Logger // "Started <connector>"
	jetty       *slog.Logger // the server's own lines
	exceptions  *slog.Logger // LoggingExceptionMapper
	health      *HealthCheck
	auth        *auth.Auth // nil: access control off

	appMux, adminMux *http.ServeMux
	appHandler       http.Handler
	adminHandler     http.Handler
	connectors       []connector // application ones first, in list order

	app, admin *http.Server

	mu                   sync.Mutex // guards the addresses Start sets
	appAddrs, adminAddrs []net.Addr
}

// connector is one configured listener.
type connector struct {
	admin bool        // an admin connector, else an application one
	addr  string      // host:port to bind
	tls   *tls.Config // nil: plain HTTP
}

// kind names the connector as Dropwizard does ("application", "admin").
func (c connector) kind() string {
	if c.admin {
		return "admin"
	}
	return "application"
}

// newConnectors builds the listeners of cs; list is the key ("applicationConnectors") errors
// name. An https connector's TLS stores are loaded here.
func newConnectors(cs []config.Connector, list string, admin bool) ([]connector, error) {
	out := make([]connector, 0, len(cs))
	for i, c := range cs {
		k := connector{admin: admin, addr: net.JoinHostPort(c.BindHost, strconv.Itoa(c.Port))}
		if c.Type == "https" {
			tc, err := connectorTLSConfig(c.HTTPS)
			if err != nil {
				if c.HTTPS.GoTLSDefaults { // Docker mode's errors stay as they were
					return nil, err
				}
				return nil, fmt.Errorf("server.%s.[%d]: %w", list, i, err)
			}
			k.tls = tc
		}
		out = append(out, k)
	}
	return out, nil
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
		corsEnabled: opts.Config.EnableCrossOrigin,
		root:        root,
		started:     logging.Named(root, jettyConnectorLogger),
		jetty:       logging.Named(root, jettyServerLogger),
		exceptions:  logging.Named(root, loggingExceptionMapperLogger),
		health:      NewHealthCheck(opts.Storage, clock),
		auth:        opts.Auth,
		appMux:      http.NewServeMux(),
		adminMux:    http.NewServeMux(),
	}
	apps, err := newConnectors(opts.Config.Server.ApplicationConnectors, "applicationConnectors", false)
	if err != nil {
		return nil, err
	}
	admins, err := newConnectors(opts.Config.Server.AdminConnectors, "adminConnectors", true)
	if err != nil {
		return nil, err
	}
	s.connectors = append(apps, admins...)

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
	access := accessLog{log: opts.RequestLog, clock: clock}
	s.appHandler = loggingMiddleware(requests, access, recoverMiddleware(s.exceptions, app))
	// Admin chain: logging → recover → mux.
	access.admin = true
	s.adminHandler = loggingMiddleware(requests, access, recoverMiddleware(s.exceptions, s.adminMux))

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

// Start binds every connector, application ones first, each list in order, then serves each
// in a goroutine. If a bind fails, the listeners already bound are closed, nothing is served,
// and the error names the address. As Jetty, a "Started" line is logged per connector once all
// are bound.
func (s *Server) Start() error {
	lns := make([]net.Listener, 0, len(s.connectors))
	for _, c := range s.connectors {
		ln, err := net.Listen("tcp", c.addr) //nolint:noctx // Start has no ctx, and Listen's would only bound resolving the bind address
		if err != nil {
			for _, l := range lns {
				_ = l.Close()
			}
			return fmt.Errorf("listen on %s: %w", c.addr, err)
		}
		s.mu.Lock()
		if c.admin {
			s.adminAddrs = append(s.adminAddrs, ln.Addr())
		} else {
			s.appAddrs = append(s.appAddrs, ln.Addr())
		}
		s.mu.Unlock()
		lns = append(lns, ln)
	}
	for i, c := range s.connectors {
		ln, scheme := lns[i], "http"
		if c.tls != nil {
			ln, scheme = tls.NewListener(ln, c.tls), "https"
		}
		s.started.Info("Started "+c.kind()+" connector", "scheme", scheme, "address", ln.Addr().String())
		srv := s.app
		if c.admin {
			srv = s.admin
		}
		go s.serve(srv, ln, c.kind())
	}
	return nil
}

func (s *Server) serve(srv *http.Server, ln net.Listener, name string) {
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		s.jetty.Error("HTTP server stopped", "connector", name, "error", err)
	}
}

// AppAddrs are the application listeners' addresses as Start binds them, in list order.
func (s *Server) AppAddrs() []net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.appAddrs)
}

// AdminAddrs are the admin listeners' addresses as Start binds them, in list order.
func (s *Server) AdminAddrs() []net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.adminAddrs)
}

// AppAddr is the first application listener's address once Start has bound it (nil before, or
// with no application connector).
func (s *Server) AppAddr() net.Addr { return first(s.AppAddrs()) }

// AdminAddr is the first admin listener's address once Start has bound it (nil before, or with
// no admin connector).
func (s *Server) AdminAddr() net.Addr { return first(s.AdminAddrs()) }

func first(addrs []net.Addr) net.Addr {
	if len(addrs) == 0 {
		return nil
	}
	return addrs[0]
}

// Shutdown stops both servers gracefully: every listener closes at once, in-flight requests finish
// until ctx ends.
func (s *Server) Shutdown(ctx context.Context) error {
	var wg sync.WaitGroup
	var appErr, adminErr error
	wg.Go(func() { appErr = s.app.Shutdown(ctx) })
	wg.Go(func() { adminErr = s.admin.Shutdown(ctx) })
	wg.Wait()
	return errors.Join(appErr, adminErr)
}
