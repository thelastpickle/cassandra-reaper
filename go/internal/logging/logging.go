package logging

import "log/slog"

// LoggerAttr is the attribute holding the Java logger name, for example
// "io.cassandrareaper.service.RepairRunner".
const LoggerAttr = "logger"

// ThreadAttr is the attribute logback's %t conversion prints; records without it print "main".
const ThreadAttr = "thread"

// For returns the default logger, as it is when For is called, with the logger name attached
// at the top level.
func For(name string) *slog.Logger {
	return slog.Default().With(LoggerAttr, name)
}

// Named returns base with the logger name attached at the top level, or For(name) when base is
// nil. Components that take a *slog.Logger from their caller name it with Named where they
// build each part, once: base must be unnamed (the root logger), or records carry two names.
func Named(base *slog.Logger, name string) *slog.Logger {
	if base == nil {
		return For(name)
	}
	return base.With(LoggerAttr, name)
}
