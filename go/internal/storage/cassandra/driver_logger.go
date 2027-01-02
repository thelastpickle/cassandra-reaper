package cassandra

import (
	"context"
	"log/slog"
	"strings"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// driverLoggerName is the root logger name of Java's driver, under which its logs appear.
const driverLoggerName = "com.datastax.oss.driver"

// driverLogger routes gocql's logs to slog, under the Java driver's logger name. A field whose
// name holds "password", or whose value holds the configured password, is dropped; the password
// in a message is masked.
type driverLogger struct {
	password string
}

func (l driverLogger) Error(msg string, fields ...gocql.LogField) {
	l.log(slog.LevelError, msg, fields)
}

func (l driverLogger) Warning(msg string, fields ...gocql.LogField) {
	l.log(slog.LevelWarn, msg, fields)
}

func (l driverLogger) Info(msg string, fields ...gocql.LogField) {
	l.log(slog.LevelInfo, msg, fields)
}

func (l driverLogger) Debug(msg string, fields ...gocql.LogField) {
	l.log(slog.LevelDebug, msg, fields)
}

func (l driverLogger) log(level slog.Level, msg string, fields []gocql.LogField) {
	log := logging.For(driverLoggerName) // the default logger as it is now
	if !log.Enabled(context.Background(), level) {
		return
	}
	attrs := make([]any, 0, len(fields))
	for _, f := range fields {
		if strings.Contains(strings.ToLower(f.Name), "password") {
			continue
		}
		value := f.Value.Any()
		if l.password != "" && strings.Contains(f.Value.String(), l.password) {
			continue
		}
		attrs = append(attrs, slog.Any(f.Name, value))
	}
	if l.password != "" {
		msg = strings.ReplaceAll(msg, l.password, "****")
	}
	log.Log(context.Background(), level, msg, attrs...)
}
