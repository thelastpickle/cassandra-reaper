package config

import (
	"os"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

func TestMain(m *testing.M) { os.Exit(loggingtest.Install(m)) }
