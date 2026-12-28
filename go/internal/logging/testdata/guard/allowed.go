package guard

import "log/slog"

// root is in the test's allowed roots: its slog.New is not reported.
func root() *slog.Logger { return slog.New(slog.DiscardHandler) }

// notRoot is not.
func notRoot() *slog.Logger { return slog.New(slog.DiscardHandler) }
