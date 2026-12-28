package management

import (
	"os"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

// TestMain fails the run if a log record of these tests has no logger name.
func TestMain(m *testing.M) { os.Exit(loggingtest.Install(m)) }
