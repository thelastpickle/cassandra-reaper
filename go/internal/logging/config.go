package logging

import (
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"
)

// Config is Dropwizard's logging block (DefaultLoggingFactory): the root level, the loggers
// configured by name, and the root appenders.
type Config struct {
	Level     slog.Level     // level: the root logger's level
	Loggers   []LoggerConfig // loggers, in document order
	Appenders []Appender     // appenders: the root logger's
}

// LoggerConfig is one logging.loggers entry: a level string, or an object
// (Dropwizard's LoggerConfiguration).
type LoggerConfig struct {
	Name      string
	Level     slog.Level
	Additive  bool // the decoder's default is true, as Dropwizard's
	Appenders []Appender
}

// SystemZone stands for timeZone: system in a Config: the JVM's default zone, which NewHandlersIn
// is given. It is compared by pointer and never prints a date itself. time.Local cannot stand for
// it: cmd/reaper sets time.Local to time.UTC, and UTC appenders would then print the host's zone.
var SystemZone = time.FixedZone("system", 0)

// Appender is one appender: a console or a file (Dropwizard's ConsoleAppenderFactory and
// FileAppenderFactory, with AbstractAppenderFactory's fields).
type Appender struct {
	Type      string         // "console" or "file"
	Threshold slog.Level     // records below it are dropped
	LogFormat string         // logback pattern; never "" for NewHandler (DefaultLogFormat is Dropwizard's)
	TimeZone  *time.Location // the zone of the pattern's dates
	Target    string         // console: "stdout" or "stderr"
	File      *FileAppender  // file: its settings
	// DenyURIs are the uris of a request log appender's uri filters (UriFilterFactory): a request
	// whose path, without the query, is one of them is not written. Empty elsewhere.
	DenyURIs []string
}

// FileAppender holds FileAppenderFactory's fields (file.go writes and rolls the file).
type FileAppender struct {
	CurrentLogFilename         string
	Archive                    bool
	ArchivedLogFilenamePattern string
	ArchivedFileCount          int
	MaxFileSize                int64 // bytes; 0 when absent
	TotalSizeCap               int64 // bytes; 0 when absent
}

// DefaultLogFormat is DropwizardLayout's pattern, "%-5p [%d{ISO8601,<zone>}] %c: %m%n%dwREx",
// with the appender's zone ID in place of %dwTimeZone (AbstractAppenderFactory's own token).
const DefaultLogFormat = "%-5p [%d{ISO8601,%dwTimeZone}] %c: %m%n%dwREx"

// DefaultConfig is Dropwizard's logging with no logging block: level INFO and one console
// appender to stdout, threshold ALL (AbstractAppenderFactory's TRACE, the lowest level a Go
// record can have), zone UTC, the default pattern.
func DefaultConfig() Config {
	return Config{Level: slog.LevelInfo, Appenders: []Appender{{
		Type: "console", Threshold: LevelAll, LogFormat: DefaultLogFormat, TimeZone: time.UTC, Target: "stdout",
	}}}
}

// slog levels for Logback's TRACE, ALL and OFF; the others map to slog's own.
const (
	LevelTrace = slog.LevelDebug - 4
	LevelAll   = LevelTrace
	LevelOff   = slog.Level(math.MaxInt32)
)

// ParseLevel reads a Logback level name, any case. Unknown names are an error, where
// Logback would fall back silently.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "OFF":
		return LevelOff, nil
	case "ERROR":
		return slog.LevelError, nil
	case "WARN":
		return slog.LevelWarn, nil
	case "INFO":
		return slog.LevelInfo, nil
	case "DEBUG":
		return slog.LevelDebug, nil
	case "TRACE":
		return LevelTrace, nil
	case "ALL":
		return LevelAll, nil
	}
	return 0, fmt.Errorf("invalid log level %q: want OFF, ERROR, WARN, INFO, DEBUG, TRACE or ALL", s)
}
