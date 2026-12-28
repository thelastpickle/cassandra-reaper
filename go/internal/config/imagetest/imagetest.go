// Package imagetest runs the Java image's config-writing scripts in a container. It is test
// support: only the capture command (internal/config/testdata/java-image/capture) and the
// imageequiv tests of internal/config import it.
//
// A render runs render.sh (entrypoint.sh's config-writing lines) in Image, with the scripts and
// template of a java-image directory mounted where the Java Dockerfile ADDs them. The container
// gets one -e argument per entry of the Java Dockerfile's ENV block, then one per case variable
// (the case wins), as exec arguments, so values with newlines, quotes and $ pass through intact.
package imagetest

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

// Image is bash:5 (bash 5.3.20, alpine with busybox sh and sed), pinned by the digest of its
// multi-platform index, resolved on 2026-12-25.
const Image = "bash@sha256:86e6fc84d9b6aee1501da6eeaf3b5c89b7c3dc2b57de12fa4c642d02f8b66fd1"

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

// Runner renders cases with the scripts of one java-image directory.
type Runner struct {
	dir string      // absolute java-image directory
	env [][2]string // the Java Dockerfile's ENV block, in order
}

// NewRunner reads the Dockerfile of the java-image directory dir.
func NewRunner(dir string) (*Runner, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	env, err := DockerfileEnv(filepath.Join(abs, "Dockerfile"))
	if err != nil {
		return nil, err
	}
	return &Runner{dir: abs, env: env}, nil
}

// Env returns the Java Dockerfile's ENV block as a map, values unquoted.
func (r *Runner) Env() map[string]string {
	m := make(map[string]string, len(r.env))
	for _, kv := range r.env {
		m[kv[0]] = kv[1]
	}
	return m
}

// Render runs the scripts with the case variables vars and returns the rendered
// cassandra-reaper.yml. Any output on stderr is an error. Call Pull first.
func (r *Runner) Render(ctx context.Context, vars map[string]string) ([]byte, error) {
	args := []string{"run", "--rm", "--network", "none"}
	for _, f := range slices.Sorted(maps.Keys(mounts)) {
		args = append(args, "-v", filepath.Join(r.dir, f)+":"+mounts[f]+":ro")
	}
	for _, kv := range r.env {
		args = append(args, "-e", kv[0]+"="+kv[1])
	}
	for _, k := range slices.Sorted(maps.Keys(vars)) {
		args = append(args, "-e", k+"="+vars[k])
	}
	args = append(args, "--pull", "never", Image, "sh", "/render.sh")
	return docker(ctx, args)
}

// Pull pulls Image, so that a later run's stderr holds no pull progress.
func Pull(ctx context.Context) error {
	out, err := exec.CommandContext(ctx, "docker", "pull", "--quiet", Image).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker pull %s: %w: %s", Image, err, out)
	}
	return nil
}

// ContainerEnv returns the environment a container of Image starts with when the run sets
// nothing (HOME, PATH, HOSTNAME, ...).
func ContainerEnv(ctx context.Context) (map[string]string, error) {
	out, err := docker(ctx, []string{"run", "--rm", "--network", "none", "--pull", "never", Image, "env"})
	if err != nil {
		return nil, err
	}
	env := map[string]string{}
	for line := range strings.Lines(string(out)) {
		if k, v, ok := strings.Cut(strings.TrimSuffix(line, "\n"), "="); ok {
			env[k] = v
		}
	}
	return env, nil
}

func docker(ctx context.Context, args []string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: docker with arguments built here (mounts, -e pairs, the pinned image)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("docker run: %w: %s", err, stderr.String())
	}
	if stderr.Len() > 0 {
		return nil, fmt.Errorf("docker run: stderr: %s", stderr.String())
	}
	return stdout.Bytes(), nil
}

// DockerfileEnv parses the first ENV block of the Dockerfile at path (one NAME=value per line,
// joined with backslashes) into ordered name, unquoted value pairs, as dockerfileEnvAt in
// internal/config/guard_test.go does.
func DockerfileEnv(path string) ([][2]string, error) {
	f, err := os.Open(path) //nolint:gosec // G304: a test-data Dockerfile path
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
