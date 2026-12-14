package tlsstore

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// watchedStores copies the keytool stores into a temp dir and returns Settings for them.
func watchedStores(t *testing.T) Settings {
	t.Helper()
	dir := t.TempDir()
	s := Settings{Keystore: filepath.Join(dir, "keystore.jks"), Truststore: filepath.Join(dir, "truststore.jks")}
	copyFile(t, keystoreTestdata("keystore.jks"), s.Keystore)
	copyFile(t, keystoreTestdata("truststore.jks"), s.Truststore)
	return s
}

func TestWatcher_noChange(t *testing.T) {
	w := NewWatcher(watchedStores(t), 0)
	if w.Poll() {
		t.Error("Poll() = true with no change")
	}
}

func TestWatcher_rewriteKeystore(t *testing.T) {
	s := watchedStores(t)
	w := NewWatcher(s, 0)
	var mu sync.Mutex
	var calls []int
	for i := 1; i <= 3; i++ {
		w.OnChange(func() { mu.Lock(); calls = append(calls, i); mu.Unlock() })
	}
	copyFile(t, keystoreTestdata("keystore.p12"), s.Keystore)
	if !w.Poll() {
		t.Fatal("Poll() = false after rewriting the keystore")
	}
	if w.Poll() {
		t.Error("second Poll() = true with no further change")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 || calls[0] != 1 || calls[1] != 2 || calls[2] != 3 {
		t.Errorf("callbacks ran as %v, want [1 2 3]", calls)
	}
}

// Kubernetes updates a secret mount by pointing ..data at a new timestamped dir; the visible
// files are symlinks through ..data.
func TestWatcher_symlinkSwap(t *testing.T) {
	mount := t.TempDir()
	mustMkdir(t, filepath.Join(mount, "..2026_01"))
	copyFile(t, keystoreTestdata("truststore.jks"), filepath.Join(mount, "..2026_01", "truststore.jks"))
	mustSymlink(t, "..2026_01", filepath.Join(mount, "..data"))
	mustSymlink(t, filepath.Join("..data", "truststore.jks"), filepath.Join(mount, "truststore.jks"))

	ksDir := t.TempDir()
	s := Settings{Keystore: filepath.Join(ksDir, "keystore.jks"), Truststore: filepath.Join(mount, "truststore.jks")}
	copyFile(t, keystoreTestdata("keystore.jks"), s.Keystore)

	w := NewWatcher(s, 0)
	reloaded := 0
	w.OnChange(func() { reloaded++ })

	oldCA := mTLSServer(t, "server")
	newCA := mTLSServer(t, "other-server")
	if _, err := get(t, oldCA, mustConfig(t, s, "")); err != nil {
		t.Fatalf("before swap: %v", err)
	}

	mustMkdir(t, filepath.Join(mount, "..2026_02"))
	copyFile(t, keystoreTestdata("other-truststore.jks"), filepath.Join(mount, "..2026_02", "truststore.jks"))
	mustSymlink(t, "..2026_02", filepath.Join(mount, "..data_tmp"))
	if err := os.Rename(filepath.Join(mount, "..data_tmp"), filepath.Join(mount, "..data")); err != nil {
		t.Fatal(err)
	}

	if !w.Poll() {
		t.Fatal("Poll() = false after the ..data swap")
	}
	if w.Poll() {
		t.Error("second Poll() = true with no further change")
	}
	if reloaded != 1 {
		t.Errorf("callback ran %d times, want 1", reloaded)
	}
	if _, err := get(t, newCA, mustConfig(t, s, "")); err != nil {
		t.Errorf("after swap, server signed by the new CA: %v", err)
	}
	if _, err := get(t, oldCA, mustConfig(t, s, "")); err == nil {
		t.Error("after swap, server signed by the old CA is still trusted")
	}
}

func TestWatcher_truststoresDir(t *testing.T) {
	dir := t.TempDir()
	copyFile(t, keystoreTestdata("truststore.jks"), filepath.Join(dir, "prod-truststore.jks"))
	w := NewWatcher(Settings{TruststoresDir: dir}, 0)

	x := filepath.Join(dir, "x.jks")
	copyFile(t, keystoreTestdata("truststore.jks"), x)
	if !w.Poll() {
		t.Error("Poll() = false after creating x.jks")
	}
	if err := os.Remove(x); err != nil {
		t.Fatal(err)
	}
	if !w.Poll() {
		t.Error("Poll() = false after deleting x.jks")
	}
	copyFile(t, keystoreTestdata("other-truststore.jks"), filepath.Join(dir, "prod-truststore.jks"))
	if !w.Poll() {
		t.Error("Poll() = false after rewriting prod-truststore.jks")
	}
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if w.Poll() {
		t.Error("Poll() = true after creating a non-.jks file")
	}
}

func TestWatcher_truststoresDirMissingAtStart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "stores")
	w := NewWatcher(Settings{TruststoresDir: dir}, 0)
	mustMkdir(t, dir)
	copyFile(t, keystoreTestdata("truststore.jks"), filepath.Join(dir, "prod-truststore.jks"))
	if w.Poll() {
		t.Error("Poll() = true for a truststores dir that did not exist at NewWatcher")
	}
}

func TestWatcher_Run(t *testing.T) {
	s := watchedStores(t)
	w := NewWatcher(s, 10*time.Millisecond)
	fired := make(chan struct{}, 1)
	w.OnChange(func() {
		select {
		case fired <- struct{}{}:
		default:
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()

	copyFile(t, keystoreTestdata("other-truststore.jks"), s.Truststore)
	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("no callback within 5s")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func mustMkdir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
}

func mustSymlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}
