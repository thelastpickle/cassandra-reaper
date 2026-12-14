// Command reaper is the Go rewrite of Cassandra Reaper. It mirrors
// io.cassandrareaper.ReaperApplication: for now it prints its version and runs the startup
// guards; RGO-43 wires the servers, storage and repair engine behind it.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

// run writes the version to stdout, loads and checks the configuration from environ, and
// returns the process exit code: 1 when the configuration is refused.
func run(environ []string, stdout, stderr io.Writer) int {
	fmt.Fprintf(stdout, "reaper %s\n", version)
	if _, _, err := config.Startup(environ, stderr); err != nil {
		fmt.Fprintf(stderr, "reaper: %v\n", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run(os.Environ(), os.Stdout, os.Stderr))
}
