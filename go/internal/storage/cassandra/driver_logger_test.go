package cassandra

import (
	"errors"
	"strings"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

var _ gocql.StructuredLogger = driverLogger{}

func TestDriverLogger_levelsAndNoPassword(t *testing.T) {
	buf := captureLog(t)
	const secret = "s3cr3t-sentinel"
	l := driverLogger{password: secret}
	l.Error("e1", gocql.NewLogFieldString("host", "10.0.0.1"), gocql.NewLogFieldInt("port", 9042))
	l.Warning("w1", gocql.NewLogFieldError("err", errors.New("refused")))
	l.Info("i1", gocql.NewLogFieldBool("up", true))
	l.Debug("d1", gocql.NewLogFieldString("password", "anything"),
		gocql.NewLogFieldString("Auth_Password_Hint", "x"),
		gocql.NewLogFieldString("note", "the "+secret+" leaked"),
		gocql.NewLogFieldString("kept", "yes"))
	l.Info("msg with " + secret)

	out := buf.String()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 5 {
		t.Fatalf("%d lines, want 5:\n%s", len(lines), out)
	}
	for i, want := range []string{
		`level=ERROR msg=e1 logger=com.datastax.oss.driver host=10.0.0.1 port=9042`,
		`level=WARN msg=w1 logger=com.datastax.oss.driver err=refused`,
		`level=INFO msg=i1 logger=com.datastax.oss.driver up=true`,
		`level=DEBUG msg=d1 logger=com.datastax.oss.driver kept=yes`,
		`level=INFO msg="msg with ****" logger=com.datastax.oss.driver`,
	} {
		if !strings.Contains(lines[i], want) {
			t.Errorf("line %d = %q, want it to contain %q", i, lines[i], want)
		}
	}
	if strings.Contains(out, secret) || strings.Contains(out, "anything") || strings.Contains(out, "Hint") {
		t.Errorf("a password reached the log:\n%s", out)
	}
}

func TestDriverLogger_emptyPasswordDropsNothing(t *testing.T) {
	buf := captureLog(t)
	driverLogger{}.Info("m", gocql.NewLogFieldString("k", "v"))
	if !strings.Contains(buf.String(), "msg=m logger=com.datastax.oss.driver k=v") {
		t.Errorf("log = %q", buf)
	}
}
