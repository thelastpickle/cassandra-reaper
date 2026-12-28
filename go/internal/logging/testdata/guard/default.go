package guard

import "log/slog"

func useDefault() { slog.Default().Info("x") }
