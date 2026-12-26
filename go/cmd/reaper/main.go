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
	_ "time/tzdata" // the image has no /usr/share/zoneinfo: zone IDs in timeZone and %d load (CFG-15)

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// reaperApplicationLogger is the Java logger of ReaperApplication: the startup, purge and
// shutdown lines of the server command.
const reaperApplicationLogger = "io.cassandrareaper.ReaperApplication"

// reaperDbMigrationCommandLogger is the Java logger of the schema-migration command.
const reaperDbMigrationCommandLogger = "io.cassandrareaper.ReaperDbMigrationCommand"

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
		return runSchemaMigration(environ, stdout, stderr) //nolint:contextcheck // the statements autocommit: a first signal must not leave a half-applied schema, a second one exits
	case "register-clusters":
		return runRegisterClusters(ctx, args[1:], environ, stdout)
	case "--version", "version":
		// Go only: Java's image has no version command.
		fmt.Fprintf(stdout, "reaper %s\n", version)
		return 0
	default:
		// Deviation: entrypoint.sh ends with exec "$@", running any command. Here an unknown
		// command is a usage error (docker run --entrypoint runs anything else).
		fmt.Fprintf(stderr, "reaper: unknown command %q\n%s", cmd, usage)
		return 2
	}
}

// startup is what every command that reads the configuration does first: UTC as the process
// zone, then the configuration and its guards, then the logger as slog's default. It returns
// the root logger, without a logger name: components name their own records, and commands
// name theirs with logging.Named. The request log is nil when there is none. The closer closes
// the log files (the request log's too): the command closes it last, once nothing logs any more.
// On error it prints the error to stderr and returns nil.
func startup(environ []string, stdout, stderr io.Writer) (*config.Config, *slog.Logger, *logging.RequestLog, io.Closer) {
	// Java: DateTimeZone.setDefault(DateTimeZone.UTC) ("Using UTC times everywhere as default").
	// Joda dates are UTC whatever TZ says; time.Local is what Go's parsing and formatting of
	// zone-less times uses (RGO-40's scheduleTriggerTime and first activation).
	// Written only when it changes, so that tests running several servers in one process do
	// not write it while an earlier server's last goroutines read it.
	if time.Local != time.UTC {
		time.Local = time.UTC
	}
	// Java: checkConfiguration(config), plus RGO-03's guards.
	cfg, logger, requestLog, closer, err := config.Startup(config.StartupOptions{}, environ, stdout)
	if err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		return nil, nil, nil, nil
	}
	slog.SetDefault(logger)
	logging.Named(logger, reaperApplicationLogger).Info("reaper " + version)
	return cfg, logger, requestLog, closer
}

// runSchemaMigration opens the storage, which runs the migrations, then closes it.
//
// Java: ReaperDbMigrationCommand.run (InitializeStorage...initializeStorageBackend, then
// System.exit(0))
func runSchemaMigration(environ []string, stdout, stderr io.Writer) int {
	cfg, logger, _, closer := startup(environ, stdout, stderr)
	if cfg == nil {
		return 1
	}
	defer closeLogs(closer, stderr)
	store, err := storage.NewStorage(cfg.PersistenceStoragePath, storage.Options{})
	if err != nil {
		logging.Named(logger, reaperDbMigrationCommandLogger).Error("Schema migration failed", "error", err)
		return 1
	}
	if err := store.Close(); err != nil {
		return 1
	}
	return 0
}

// closeLogs closes the log files, last; an error goes to stderr, the logger being gone.
func closeLogs(closer io.Closer, stderr io.Writer) {
	if err := closer.Close(); err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
	}
}

// main runs the command with a context that the first SIGTERM or SIGINT ends. A second signal
// during the shutdown exits 1 at once.
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigs
		cancel()
		<-sigs
		fmt.Fprintln(os.Stderr, "reaper: second signal, exiting now")
		os.Exit(1)
	}()
	os.Exit(run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr))
}
