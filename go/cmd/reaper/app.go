package main

import (
	"context"
	"io"
)

// appDeps are the parts tests replace; zero values are the real ones.
type appDeps struct{}

// runServer runs the server until ctx ends. Filled in by the wiring task.
func runServer(_ context.Context, environ []string, stdout, stderr io.Writer, _ appDeps) int {
	if cfg, _ := startup(environ, stdout, stderr); cfg == nil {
		return 1
	}
	return 0
}
