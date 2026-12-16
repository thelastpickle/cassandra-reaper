// Command reaper is the Go rewrite of Cassandra Reaper. It mirrors io.cassandrareaper.ReaperApplication
// and the image's entrypoint.sh: with no argument (or cassandra-reaper) it runs the server,
// schema-migration migrates the SQLite storage and exits, and register-clusters registers
// clusters with a running Reaper.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `Usage:
  reaper [cassandra-reaper]                                   run the server
  reaper schema-migration                                     migrate the storage and exit
  reaper register-clusters <seeds> <reaperHost> [reaperPort]  register clusters with a running Reaper
  reaper --version                                            print the version
`

// run dispatches on args (os.Args[1:]) as entrypoint.sh does on "$1" and returns the process
// exit code. ctx ends the server (SIGTERM/SIGINT in main).
func run(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	cmd := ""
	if len(args) > 0 {
		cmd = args[0]
	}
	switch cmd {
	case "", "cassandra-reaper":
		return runServer(ctx, environ, stdout, stderr, appDeps{})
	case "schema-migration":
		return runSchemaMigration(environ, stdout, stderr)
	case "register-clusters":
		return runRegisterClusters(ctx, args[1:], environ, stdout)
	case "--version", "version":
		// Go only: Java's image has no version command.
		fmt.Fprintf(stdout, "reaper %s\n", version)
		return 0
	default:
		// Deviation: entrypoint.sh ends with exec "$@", running any command. The distroless
		// image has nothing else to run, so an unknown command is a usage error.
		fmt.Fprintf(stderr, "reaper: unknown command %q\n%s", cmd, usage)
		return 2
	}
}

// startup is what every command that reads the configuration does first: UTC as the process
// zone, then the configuration and its guards, then the logger as slog's default. On error it
// prints the error to stderr and returns nil.
func startup(environ []string, stdout, stderr io.Writer) (*config.Config, *slog.Logger) {
	// Java: DateTimeZone.setDefault(DateTimeZone.UTC) ("Using UTC times everywhere as default").
	// Joda dates are UTC whatever TZ says; time.Local is what Go's parsing and formatting of
	// zone-less times uses (RGO-40's scheduleTriggerTime and first activation).
	time.Local = time.UTC
	// Java: checkConfiguration(config), plus RGO-03's guards.
	cfg, logger, err := config.Startup(environ, stdout)
	if err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		return nil, nil
	}
	slog.SetDefault(logger)
	logger.Info("reaper " + version)
	return cfg, logger
}

// runSchemaMigration opens the storage, which runs the migrations, then closes it.
//
// Java: ReaperDbMigrationCommand.run (InitializeStorage...initializeStorageBackend, then
// System.exit(0))
func runSchemaMigration(environ []string, stdout, stderr io.Writer) int {
	cfg, logger := startup(environ, stdout, stderr)
	if cfg == nil {
		return 1
	}
	store, err := storage.NewStorage(cfg.PersistenceStoragePath, storage.Options{})
	if err != nil {
		logger.Error("Schema migration failed", "error", err)
		return 1
	}
	if err := store.Close(); err != nil {
		return 1
	}
	return 0
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	code := run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
