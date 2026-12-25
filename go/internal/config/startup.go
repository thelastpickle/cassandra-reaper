package config

import (
	"io"
	"log/slog"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// Startup is the single entry point for every reaper command (RGO-43's schema-migration
// subcommand included): it loads the configuration from environ ("NAME=value" entries),
// refuses unsupported configurations, builds the logger and the request log on logOut
// (logging.NewHandlers over cfg.Logging and cfg.Server.RequestLog, both console targets writing
// to logOut) and logs every Load
// warning and every ignored-variable warning at Warn level, named reaperApplicationLogger. The
// logger it returns is the root logger, without a logger name; the request log is nil when it
// writes nothing (env mode, appenders: []). The closer closes the log files of both (file
// appenders), after their pending compression: the caller closes it last, once nothing logs any
// more. On error every result but the error is nil.
func Startup(environ []string, logOut io.Writer) (*Config, *slog.Logger, *logging.RequestLog, io.Closer, error) {
	env := environMap(environ)
	cfg, warnings, err := Load(func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if err := Validate(cfg); err != nil {
		return nil, nil, nil, nil, err
	}
	h, requestLog, closer, err := logging.NewHandlers(cfg.Logging, cfg.Server.RequestLog, logOut, logOut)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	log := slog.New(h)
	app := logging.Named(log, reaperApplicationLogger)
	for _, w := range append(warnings, IgnoredVarWarnings(environ, cfg)...) {
		app.Warn(w.Message, slog.String("var", w.Var))
	}
	return cfg, log, requestLog, closer, nil
}

// reaperApplicationLogger names Startup's warnings (Go only) after ReaperApplication, where Java
// checks the configuration.
const reaperApplicationLogger = "io.cassandrareaper.ReaperApplication"
