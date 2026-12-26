package guard

import "log/slog"

func build() *slog.Logger { return slog.New(slog.DiscardHandler) }
