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
