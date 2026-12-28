package testdata

import "log/slog"

// A testdata directory below the walked root is skipped: this is never reported.
func skipped() { slog.Info("x") }
