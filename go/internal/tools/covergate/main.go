package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout))
}

// run executes covergate and returns the exit code: 0 at or above the floor,
// 1 below it, 2 on bad flags or unreadable input.
func run(args []string, stdout io.Writer) int {
	fs := flag.NewFlagSet("covergate", flag.ContinueOnError)
	fs.SetOutput(stdout)
	profile := fs.String("profile", "coverage.out", "coverage profile written by go test -coverprofile")
	owned := fs.String("owned", "", "if set, write the owned-only profile here")
	root := fs.String("root", ".", "module root holding go.mod")
	minPct := fs.Float64("min", 80, "minimum owned coverage, in percent")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	f, err := os.Open(*profile)
	if err != nil {
		fmt.Fprintf(stdout, "covergate: %v\n", err)
		return 2
	}
	defer f.Close() //nolint:errcheck // opened for reading: nothing to flush
	sum, lines, err := Analyze(f, *root, func(rel string) (bool, error) {
		return IsGeneratedFile(filepath.Join(*root, rel))
	})
	if err != nil {
		fmt.Fprintf(stdout, "covergate: %s: %v\n", *profile, err)
		return 2
	}
	if *owned != "" {
		if err := os.WriteFile(*owned, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil { //nolint:gosec // G306: a coverage profile, as readable as the one go test writes
			fmt.Fprintf(stdout, "covergate: %v\n", err)
			return 2
		}
	}

	ownedPct := Percent(sum.OwnedCovered, sum.OwnedStmts)
	fmt.Fprintf(stdout, "owned:     %.1f%% of statements (%d/%d), floor %g%%\n", ownedPct, sum.OwnedCovered, sum.OwnedStmts, *minPct)
	fmt.Fprintf(stdout, "generated: %.1f%% of statements (%d/%d), not gated\n", Percent(sum.GenCovered, sum.GenStmts), sum.GenCovered, sum.GenStmts)
	if ownedPct < *minPct {
		fmt.Fprintf(stdout, "FAIL: owned coverage %.1f%% is below the %g%% floor\n", ownedPct, *minPct)
		return 1
	}
	return 0
}
