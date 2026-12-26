package config

import (
	"io"
	"log/slog"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// StartupOptions are what a command gives Startup besides the environment.
type StartupOptions struct {
	// File is the configuration file of reaper server <file> and schema-migration <file>;
	// "" is Docker mode.
	File string
	// SystemZone is the JVM's default zone, the one logback prints a %d without a zone and names
	// archives in (logging.NewHandlersIn); nil is time.Local.
	SystemZone *time.Location
	// LogClock is the log files' clock, which decides their rollovers (logging.NewHandlersIn);
	// nil is time.Now. Only tests set it.
	LogClock func() time.Time
}

// Startup is the single entry point for every reaper command (RGO-43's schema-migration
// subcommand included). It loads the configuration and refuses unsupported ones, builds the
// logger and the request log on logOut (logging.NewHandlersIn over cfg.Logging and
// cfg.Server.RequestLog in opts.SystemZone, both console targets writing to logOut) and logs
// the warnings at Warn level, named reaperApplicationLogger:
//   - Docker mode (opts.File ""): the configuration comes from environ ("NAME=value" entries)
//     through FromImage and Validate; the warnings are FromImage's and IgnoredVarWarnings'.
//   - File mode: FromFile with environ as the ${…} lookup, logged first as "Reading
//     configuration from <file>" at Info; the warnings are FromFile's, at YAML paths.
//
// The logger it returns is the root logger, without a logger name; the request log is nil when
// it writes nothing (Docker mode, appenders: []). The closer closes the log files of both (file
// appenders), after their pending compression: the caller closes it last, once nothing logs any
// more. On error every result but the error is nil.
func Startup(opts StartupOptions, environ []string, logOut io.Writer) (*Config, *slog.Logger, *logging.RequestLog, io.Closer, error) {
	env := environMap(environ)
	lookup := func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}
	var (
		cfg      *Config
		warnings []Warning
		err      error
	)
	if opts.File == "" {
		cfg, warnings, err = FromImage(lookup)
		if err == nil {
			err = Validate(cfg)
		}
	} else {
		cfg, warnings, err = FromFile(opts.File, lookup)
	}
	if err != nil {
		return nil, nil, nil, nil, err
	}
	system := opts.SystemZone
	if system == nil {
		system = time.Local
	}
	h, requestLog, closer, err := logging.NewHandlersIn(cfg.Logging, cfg.Server.RequestLog, logOut, logOut, system, opts.LogClock)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	log := slog.New(h)
	app := logging.Named(log, reaperApplicationLogger)
	if opts.File == "" {
		warnings = append(warnings, IgnoredVarWarnings(environ, cfg)...)
	} else {
		app.Info("Reading configuration from " + opts.File)
	}
	for _, w := range warnings {
		app.Warn(w.Message, slog.String("var", w.Var))
	}
	return cfg, log, requestLog, closer, nil
}

// reaperApplicationLogger names Startup's warnings (Go only) after ReaperApplication, where Java
// checks the configuration.
const reaperApplicationLogger = "io.cassandrareaper.ReaperApplication"
