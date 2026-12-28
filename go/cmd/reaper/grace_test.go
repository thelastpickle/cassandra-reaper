package main

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// The HTTP drain is bounded by server.shutdownGracePeriod, within the overall shutdown.
func TestShutdown_gracePeriodBoundsTheDrain(t *testing.T) {
	cfg := &config.Config{Server: config.Server{
		ApplicationConnectors: []config.Connector{{Type: "http", BindHost: "127.0.0.1"}},
		ShutdownGracePeriod:   200 * time.Millisecond,
	}}
	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"), storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	srv, err := api.New(api.Options{Config: cfg, Storage: store})
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	srv.HandleApp("GET /hang", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, err := client.Get("http://" + srv.AppAddr().String() + "/hang"); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-started
	a := &app{cfg: cfg, srv: srv}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	begin := time.Now()
	err = a.stopAll(ctx)
	if d := time.Since(begin); d < 150*time.Millisecond || d > 2*time.Second {
		t.Errorf("stopAll took %v, want about the 200ms grace period", d)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("stopAll = %v, want the drain's deadline", err)
	}
	close(release)
	<-done
	_ = srv.Shutdown(context.Background())
}
