package guard

import (
	"log/slog"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

const cleanLogger = "io.cassandrareaper.Clean"

func clean() *slog.Logger {
	log := logging.For(cleanLogger)
	log.Info("named", slog.String("k", "v"))
	return log
}
