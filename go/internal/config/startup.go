package config

import (
	"io"
	"log/slog"
)

// Startup is the single entry point for every reaper command (RGO-43's schema-migration
// subcommand included): it loads the configuration from environ ("NAME=value" entries),
// refuses unsupported configurations, builds the logger on logOut and logs every Load
// warning and every ignored-variable warning at Warn level. On error the config and logger
// are nil.
func Startup(environ []string, logOut io.Writer) (*Config, *slog.Logger, error) {
	env := environMap(environ)
	cfg, warnings, err := Load(func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	})
	if err != nil {
		return nil, nil, err
	}
	if err := Validate(cfg); err != nil {
		return nil, nil, err
	}
	log := NewLogger(cfg.Logging, logOut)
	for _, w := range append(warnings, IgnoredVarWarnings(environ, cfg)...) {
		log.Warn(w.Message, slog.String("var", w.Var))
	}
	return cfg, log, nil
}
