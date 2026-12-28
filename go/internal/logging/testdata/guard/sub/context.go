package sub

import (
	"context"
	"log/slog"
)

func ctxLog(ctx context.Context) { slog.ErrorContext(ctx, "x") }
