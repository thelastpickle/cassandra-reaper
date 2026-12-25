// Command capture renders the Java image's cassandra-reaper.yml for each case of
// internal/config/testdata/image/*.json by running the real master scripts (copied next to this
// directory) in imagetest.Image, and writes each result to the matching .out file.
//
// Run from go/: go run ./internal/config/testdata/java-image/capture [case ...]
//
// Each case is a JSON object of variable name to string value; see package imagetest for how
// the container gets them.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/imagetest"
)

const (
	javaDir = "internal/config/testdata/java-image"
	caseDir = "internal/config/testdata/image"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "capture:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, only []string) error {
	r, err := imagetest.NewRunner(javaDir)
	if err != nil {
		return err
	}
	if err := imagetest.Pull(ctx); err != nil {
		return err
	}
	cases, err := filepath.Glob(filepath.Join(caseDir, "*.json"))
	if err != nil {
		return err
	}
	for _, path := range cases {
		name := strings.TrimSuffix(filepath.Base(path), ".json")
		if len(only) > 0 && !slices.Contains(only, name) {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var vars map[string]string
		if err := json.Unmarshal(raw, &vars); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		out, err := r.Render(ctx, vars)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if err := os.WriteFile(strings.TrimSuffix(path, ".json")+".out", out, 0o644); err != nil {
			return err
		}
		fmt.Println("captured", name)
	}
	return nil
}
