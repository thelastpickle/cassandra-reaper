// Package logging gives every log record the name of the Java logger it would have had.
//
// Reaper's Java code logs through SLF4J loggers named after their class
// (io.cassandrareaper.service.RepairRunner). The Go port keeps those names in the LoggerAttr
// attribute, so that logging.loggers entries written for Java, such as
// "io.cassandrareaper.service: DEBUG", keep matching. Go code ported from a Java class takes
// that class's name; Go-only code takes the name of the nearest Java class.
//
// For resolves slog.Default() at each call. Never keep its result in a package-level variable:
// main sets the default logger at startup, after package initialization.
//
// ThreadAttr is the attribute logback's %t prints (main when absent). It is reserved: nothing
// sets it yet.
//
// This package imports only the standard library: internal/config imports it.
package logging
