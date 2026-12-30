// Command reaper is the Go rewrite of Cassandra Reaper. It mirrors io.cassandrareaper.ReaperApplication
// and the image's entrypoint.sh: with no argument (or cassandra-reaper) it runs the server from
// the REAPER_* variables (Docker mode), server <file> runs it from a cassandra-reaper.yml (file
// mode, as ReaperApplication server <file>), schema-migration [<file>] migrates the storage
// (SQLite or Cassandra) and exits, and register-clusters registers clusters with a
// running Reaper.
package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // the image has no /usr/share/zoneinfo: zone IDs in timeZone and %d load (CFG-15)

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage/cassandra"
)

// reaperApplicationLogger is the Java logger of ReaperApplication: the startup, purge and
// shutdown lines of the server command.
const reaperApplicationLogger = "io.cassandrareaper.ReaperApplication"

// reaperDbMigrationCommandLogger is the Java logger of the schema-migration command.
const reaperDbMigrationCommandLogger = "io.cassandrareaper.ReaperDbMigrationCommand"

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `Usage:
  reaper [cassandra-reaper]                                   run the server, configured by REAPER_* variables
  reaper server <file>                                        run the server, configured by a cassandra-reaper.yml
  reaper schema-migration [<file>]                            migrate the storage and exit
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
		// Java: the image's entrypoint.sh tests only "$1" and ignores the rest, so extra
		// arguments are ignored here too: Docker mode must not change (spec anti-goal).
		return runServer(ctx, "", environ, stdout, stderr, appDeps{})
	case "server":
		if len(args) < 2 {
			// Java: Dropwizard builds the default configuration, which Reaper fails on (exit 1).
			fmt.Fprintf(stderr, "reaper: server needs a configuration file\n%s", usage)
			return 1
		}
		if !fileArgs(args, stderr) {
			return 1
		}
		return runServer(ctx, args[1], environ, stdout, stderr, appDeps{})
	case "schema-migration":
		if !fileArgs(args, stderr) {
			return 1
		}
		file := ""
		if len(args) == 2 {
			file = args[1]
		}
		return runSchemaMigration(file, environ, stdout, stderr) //nolint:contextcheck // the statements autocommit: a first signal must not leave a half-applied schema, a second one exits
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

// fileArgs reports whether args (a command and its arguments) has at most one argument, the
// file; otherwise it prints argparse's error and the usage to stderr, as Dropwizard's commands
// do before they exit 1.
func fileArgs(args []string, stderr io.Writer) bool {
	if len(args) <= 2 {
		return true
	}
	fmt.Fprintf(stderr, "reaper: unrecognized arguments: '%s'\n%s", args[2], usage)
	return false
}

// startup is what every command that reads the configuration does first: UTC as the process
// zone, then the configuration of file ("" for Docker mode) and its guards, then the logger as
// slog's default. It returns the root logger, without a logger name: components name their own
// records, and commands name theirs with logging.Named. The request log is nil when there is none. The closer closes
// the log files (the request log's too): the command closes it last, once nothing logs any more.
// On error it prints the error to stderr and returns nil.
//
// migration says the caller is schema-migration, which runs on Cassandra storage.
func startup(file string, environ []string, stdout, stderr io.Writer, logClock func() time.Time, migration bool) (*config.Config, *slog.Logger, *logging.RequestLog, io.Closer) {
	// The JVM's default zone, read before it is forced to UTC: logback's %d without a zone and
	// archive names use it, since DateTimeZone.setDefault changes Joda's zone only (CFG-16).
	system := time.Local
	// Java: DateTimeZone.setDefault(DateTimeZone.UTC) ("Using UTC times everywhere as default").
	// Joda dates are UTC whatever TZ says; time.Local is what Go's parsing and formatting of
	// zone-less times uses (RGO-40's scheduleTriggerTime and first activation).
	// Written only when it changes, so that tests running several servers in one process do
	// not write it while an earlier server's last goroutines read it.
	if time.Local != time.UTC {
		time.Local = time.UTC
	}
	// Java: checkConfiguration(config), plus RGO-03's guards.
	cfg, logger, requestLog, closer, err := config.Startup(config.StartupOptions{File: file, SystemZone: system, LogClock: logClock}, environ, stdout)
	if err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		return nil, nil, nil, nil
	}
	if err := refuseUnwiredStorage(cfg, file, migration); err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		closeLogs(closer, stderr)
		return nil, nil, nil, nil
	}
	slog.SetDefault(logger)
	logging.Named(logger, reaperApplicationLogger).Info("reaper " + version)
	return cfg, logger, requestLog, closer
}

// refuseUnwiredStorage refuses Cassandra storage, which the configuration accepts and the server
// does not serve yet: StorageType names the setting of file ("" for Docker mode). schema-migration
// (migration) runs on it.
func refuseUnwiredStorage(cfg *config.Config, file string, migration bool) error {
	if !strings.EqualFold(cfg.StorageType, "cassandra") || migration {
		return nil
	}
	name := "storageType"
	if file == "" {
		name = "REAPER_STORAGE_TYPE"
	}
	return &config.StartupError{Var: name, Message: fmt.Sprintf("storage type %q is not wired yet in Go Reaper: use memory (SQLite) "+
		"storage until a release supports Cassandra storage.", cfg.StorageType)}
}

// runSchemaMigration opens the storage of file ("" for Docker mode), which runs the
// migrations, then closes it.
//
// Java: ReaperDbMigrationCommand.run (InitializeStorage...initializeStorageBackend, then
// System.exit(0))
func runSchemaMigration(file string, environ []string, stdout, stderr io.Writer) int {
	cfg, logger, _, closer := startup(file, environ, stdout, stderr, nil, true)
	if cfg == nil {
		return 1
	}
	defer closeLogs(closer, stderr)
	if strings.EqualFold(cfg.StorageType, "cassandra") {
		if err := migrateCassandra(*cfg.Cassandra, environ); err != nil {
			logging.Named(logger, reaperDbMigrationCommandLogger).Error("Schema migration failed", "error", err)
			return 1
		}
		return 0
	}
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

// migrateCassandra opens Java's "migration-" session, without a keyspace, and brings the
// keyspace to the schema Go uses.
//
// Java: CassandraStorageFacade(...) (REAPER_SKIP_SCHEMA_MIGRATION, MigrationManager)
func migrateCassandra(cfg config.Cassandra, environ []string) error {
	uuid, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	tlsConfig, err := cassandraTLS(cfg, environ)
	if err != nil {
		return err
	}
	session, err := cassandra.NewSession(cfg, cassandra.SessionOptions{SessionName: "migration-" + uuid.String(), NoKeyspace: true, TLS: tlsConfig})
	if err != nil {
		return err
	}
	defer session.Close()
	return cassandra.Migrate(context.Background(), session, cfg, cfg.SessionKeyspaceName,
		cassandra.MigrateOptions{SkipMigration: skipSchemaMigration(environ), TLS: tlsConfig})
}

// cassandraTLS is the TLS configuration of the Cassandra sessions, nil without cassandra.ssl. The
// stores come from JAVA_OPTS in both modes.
func cassandraTLS(cfg config.Cassandra, environ []string) (*tls.Config, error) {
	if !cfg.SSL {
		return nil, nil
	}
	return cassandra.TLSFromJavaOpts(environValue(environ, "JAVA_OPTS"))
}

// skipSchemaMigration reads REAPER_SKIP_SCHEMA_MIGRATION as Java's Boolean.parseBoolean: only
// "true", in any case, is true. The variable is read in both modes, as Java reads System.getenv.
func skipSchemaMigration(environ []string) bool {
	return strings.EqualFold(environValue(environ, "REAPER_SKIP_SCHEMA_MIGRATION"), "true")
}

// environValue is name's value in environ, the first entry's as os.Getenv; "" when not set.
func environValue(environ []string, name string) string {
	for _, kv := range environ {
		if v, ok := strings.CutPrefix(kv, name+"="); ok {
			return v
		}
	}
	return ""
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
