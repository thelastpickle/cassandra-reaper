// Package logging gives every log record the name of the Java logger it would have had.
//
// Reaper's Java code logs through SLF4J loggers named after their class
// (io.cassandrareaper.service.RepairRunner). The Go port keeps those names in the LoggerAttr
// attribute, so that logging.loggers entries written for Java, such as
// "io.cassandrareaper.service: DEBUG", keep matching. Go code ported from a Java class takes
// that class's name; Go-only code takes the name of the nearest Java class.
//
// A *slog.Logger handed across a package boundary (api.Options.Logger, auth.New,
// metrics.Handler, the logger config.Startup returns) is the root logger, without a name. The
// component names each part where it builds it, once, with Named; naming an already named
// logger would put two logger attributes on a record. A nil logger means the default logger as
// it is when the component is built.
//
// Go-only lines take a Java name that keeps Java's filters meaningful: http.request for the
// API's request debug line (Dropwizard's request log), org.eclipse.jetty.server.Server for
// net/http's error log and "HTTP server stopped", org.eclipse.jetty.server.AbstractConnector
// for "Started ... connector", io.dropwizard.jersey.errors.LoggingExceptionMapper for "Error
// handling a request", io.prometheus.client.dropwizard.DropwizardExports and
// com.codahale.metrics.MetricRegistry for the metrics code, io.cassandrareaper.ReaperApplication
// for the startup warnings and main's lines, and io.cassandrareaper.ReaperDbMigrationCommand
// for the schema-migration command.
//
// For resolves slog.Default() at each call. Never keep its result in a package-level variable:
// main sets the default logger at startup, after package initialization.
//
// ThreadAttr is the attribute logback's %t prints (main when absent). It is reserved: nothing
// sets it yet.
//
// This package imports only the standard library: internal/config imports it.
package logging
