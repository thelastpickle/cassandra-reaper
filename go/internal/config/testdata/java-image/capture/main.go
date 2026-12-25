// Command capture renders the Java image's cassandra-reaper.yml for each case of
// internal/config/testdata/image/*.json by running the real master scripts (copied next to this
// directory) in the bash:5 image, and writes each result to the matching .out file.
//
// Run from go/: go run ./internal/config/testdata/java-image/capture [case ...]
//
// Each case is a JSON object of variable name to string value. The container gets one -e
// argument per entry of the Java Dockerfile's ENV block, then one per case entry (the case
// wins), as exec arguments, so values with newlines, quotes and $ pass through intact.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const (
	// image is bash:5 (bash 5.3.20, alpine with busybox sh and sed), pinned by the digest of
	// its multi-platform index, resolved on 2026-12-25.
	image   = "bash@sha256:86e6fc84d9b6aee1501da6eeaf3b5c89b7c3dc2b57de12fa4c642d02f8b66fd1"
	javaDir = "internal/config/testdata/java-image"
	caseDir = "internal/config/testdata/image"
)

// mounts are the files the Java Dockerfile ADDs, at the paths it ADDs them to, plus render.sh.
var mounts = map[string]string{
	"cassandra-reaper.yml":        "/etc/cassandra-reaper/cassandra-reaper.yml",
	"entrypoint.sh":               "/usr/local/bin/entrypoint.sh",
	"configure-authentication.sh": "/usr/local/bin/configure-authentication.sh",
	"configure-persistence.sh":    "/usr/local/bin/configure-persistence.sh",
	"configure-metrics.sh":        "/usr/local/bin/configure-metrics.sh",
	"configure-server.sh":         "/usr/local/bin/configure-server.sh",
	"render.sh":                   "/render.sh",
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "capture:", err)
		os.Exit(1)
	}
}

func run(only []string) error {
	javaAbs, err := filepath.Abs(javaDir)
	if err != nil {
		return err
	}
	env, err := dockerfileEnv(filepath.Join(javaDir, "Dockerfile"))
	if err != nil {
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
		out, err := capture(javaAbs, env, path)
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

func capture(javaAbs string, env [][2]string, casePath string) ([]byte, error) {
	raw, err := os.ReadFile(casePath)
	if err != nil {
		return nil, err
	}
	var vars map[string]string
	if err := json.Unmarshal(raw, &vars); err != nil {
		return nil, err
	}
	args := []string{"run", "--rm", "--network", "none"}
	files := make([]string, 0, len(mounts))
	for f := range mounts {
		files = append(files, f)
	}
	slices.Sort(files)
	for _, f := range files {
		args = append(args, "-v", filepath.Join(javaAbs, f)+":"+mounts[f]+":ro")
	}
	for _, kv := range env {
		args = append(args, "-e", kv[0]+"="+kv[1])
	}
	names := make([]string, 0, len(vars))
	for k := range vars {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		args = append(args, "-e", k+"="+vars[k])
	}
	args = append(args, image, "sh", "/render.sh")
	cmd := exec.Command("docker", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%w: %s", err, stderr.String())
	}
	if stderr.Len() > 0 {
		return nil, fmt.Errorf("stderr: %s", stderr.String())
	}
	return stdout.Bytes(), nil
}

// dockerfileEnv parses the first ENV block of the Dockerfile at path (one NAME=value per line,
// joined with backslashes) into ordered name, unquoted value pairs, as dockerfileEnvAt in
// internal/config/guard_test.go does.
func dockerfileEnv(path string) ([][2]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close() //nolint:errcheck // opened for reading
	var env [][2]string
	in := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !in {
			if !strings.HasPrefix(line, "ENV ") {
				continue
			}
			in = true
			line = strings.TrimSpace(strings.TrimPrefix(line, "ENV "))
		}
		cont := strings.HasSuffix(line, `\`)
		line = strings.TrimSpace(strings.TrimSuffix(line, `\`))
		name, value, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("%s: ENV line without '=': %q", path, line)
		}
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		env = append(env, [2]string{name, value})
		if !cont {
			break
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(env) == 0 {
		return nil, fmt.Errorf("no ENV block in %s", path)
	}
	return env, nil
}
