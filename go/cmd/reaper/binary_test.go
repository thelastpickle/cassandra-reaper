package main

import (
	"bufio"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestBinary_sigtermExits0 builds the binary, starts it, waits for the ready line and sends
// SIGTERM: the process must exit 0 within 5 s.
func TestBinary_sigtermExits0(t *testing.T) {
	log := runBinary(t, nil, append(validEnviron(t), "PATH="+os.Getenv("PATH")), nil)
	if !strings.Contains(log, "Reaper stopped") {
		t.Errorf("log lacks Reaper stopped:\n%s", log)
	}
}

// TestBinary_fileServes runs reaper server <file> with only PATH in the environment: it serves
// /ping on the file's application port and exits 0 on SIGTERM.
func TestBinary_fileServes(t *testing.T) {
	port := freePort(t)
	path := configFile(t, "")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	content := strings.Replace(string(b), "    - type: http\n      port: 0\n", "    - type: http\n      port: "+strconv.Itoa(port)+"\n", 1)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	runBinary(t, []string{"server", path}, []string{"PATH=" + os.Getenv("PATH")}, func() {
		if code, body, _ := do(t, "GET", "http://127.0.0.1:"+strconv.Itoa(port)+"/ping", nil); code != 204 {
			t.Errorf("GET /ping = %d %s, want 204", code, body)
		}
	})
}

// freePort is a TCP port on 127.0.0.1 nothing listens on just now.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close() //nolint:errcheck // only its port is wanted
	return l.Addr().(*net.TCPAddr).Port
}

// runBinary builds the binary, runs it with args and env, waits for the ready line, calls
// ready (when not nil), sends SIGTERM and checks the process exits 0 within 5 s. It returns the
// output (stdout and stderr).
func runBinary(t *testing.T, args, env []string, ready func()) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds and runs the binary")
	}
	bin := filepath.Join(t.TempDir(), "reaper")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	cmd := exec.Command(bin, args...)
	cmd.Env = env
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	isReady := make(chan struct{})
	var log strings.Builder
	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			log.WriteString(sc.Text() + "\n")
			if strings.Contains(sc.Text(), "Reaper is ready to get things done!") {
				close(isReady)
			}
		}
		_, _ = io.Copy(io.Discard, stdout)
	}()
	select {
	case <-isReady:
	case <-logDone:
		t.Fatalf("exited before ready:\n%s", log.String())
	case <-time.After(30 * time.Second):
		t.Fatal("not ready after 30s")
	}
	if ready != nil {
		ready()
	}

	start := time.Now()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() {
		<-logDone
		waited <- cmd.Wait()
	}()
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("exit: %v\n%s", err, log.String())
		}
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("shutdown took %v, want under 5s", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("still running 5s after SIGTERM")
	}
	return log.String()
}
