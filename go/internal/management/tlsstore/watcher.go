package tlsstore

// Parity: Java's createSslWatcher registers a WatchService on the store directories and, on
// CREATE/DELETE/MODIFY, logs "Detected change in the SSL/TLS certificates, reloading." and clears
// the cached connections (clearHttpConnections). The Watcher polls instead (no dependency): it
// hashes the contents of each watched file read through its path, so a Kubernetes ..data symlink
// swap is seen, and runs the OnChange callbacks.
//
// Deviation: Java watches the truststore's directory only when the keystore is also set; the
// Watcher watches every configured file. It can only cause an extra reload.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// httpManagementConnectionFactoryLogger is the Java logger name of the code ported from HttpManagementConnectionFactory.
const httpManagementConnectionFactoryLogger = "io.cassandrareaper.management.http.HttpManagementConnectionFactory"

// DefaultWatchInterval is the poll interval when NewWatcher is given 0.
const DefaultWatchInterval = 10 * time.Second

// Watcher detects changes to the keystore, the truststore and the *.jks files of the truststores
// dir.
type Watcher struct {
	settings Settings
	dir      string // truststores dir, "" if it was not a directory at NewWatcher
	interval time.Duration

	mu          sync.Mutex // guards fingerprint and callbacks; serialises Poll
	fingerprint string
	callbacks   []func()
}

// NewWatcher fingerprints the stores in s. The truststores dir is watched only if it is a
// directory now. interval 0 means DefaultWatchInterval.
//
// Java: HttpManagementConnectionFactory constructor (watch flags), createSslWatcher
func NewWatcher(s Settings, interval time.Duration) *Watcher {
	if interval <= 0 {
		interval = DefaultWatchInterval
	}
	w := &Watcher{settings: s, interval: interval}
	if s.TruststoresDir != "" {
		if fi, err := os.Stat(s.TruststoresDir); err == nil && fi.IsDir() {
			w.dir = s.TruststoresDir
		}
	}
	w.fingerprint = w.compute()
	return w
}

// OnChange registers f to run after a change is detected. Callbacks run in registration order,
// on the goroutine that calls Poll.
func (w *Watcher) OnChange(f func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.callbacks = append(w.callbacks, f)
}

// Poll checks the stores once. If they changed since the last check (or NewWatcher), it logs,
// runs the callbacks and returns true.
//
// Java: HttpManagementConnectionFactory.createSslWatcher (event loop)
func (w *Watcher) Poll() bool {
	w.mu.Lock()
	fp := w.compute()
	if fp == w.fingerprint {
		w.mu.Unlock()
		return false
	}
	w.fingerprint = fp
	callbacks := append([]func(){}, w.callbacks...)
	w.mu.Unlock()

	logging.For(httpManagementConnectionFactoryLogger).Info("Detected change in the SSL/TLS certificates, reloading.")
	for _, f := range callbacks {
		f()
	}
	return true
}

// Run polls every interval until ctx is done.
func (w *Watcher) Run(ctx context.Context) {
	t := time.NewTicker(w.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.Poll()
		}
	}
}

// compute returns the fingerprint of every watched file: its path and the sha256 of its
// contents, or a marker if it can't be read.
func (w *Watcher) compute() string {
	var paths []string
	for _, p := range []string{w.settings.Keystore, w.settings.Truststore} {
		if p != "" {
			paths = append(paths, p)
		}
	}
	if w.dir != "" {
		entries, err := os.ReadDir(w.dir)
		if err != nil {
			paths = append(paths, w.dir) // unreadable dir: fingerprinted as unreadable
		}
		var names []string
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".jks") {
				names = append(names, e.Name())
			}
		}
		sort.Strings(names)
		for _, n := range names {
			paths = append(paths, filepath.Join(w.dir, n))
		}
	}

	var b strings.Builder
	for _, p := range paths {
		b.WriteString(p)
		b.WriteByte('=')
		if data, err := os.ReadFile(p); err == nil { //nolint:gosec // G304: the configured stores and the files ReadDir lists; only their hash is kept
			sum := sha256.Sum256(data)
			b.WriteString(hex.EncodeToString(sum[:]))
		} else {
			b.WriteString("unreadable")
		}
		b.WriteByte('\n')
	}
	return b.String()
}
