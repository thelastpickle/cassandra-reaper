package logging_test

import (
	"bytes"
	"compress/gzip"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// The acceptance criterion: Java's packaged sample's logging block, read as file mode reads it,
// writes reaper.log and reaper-<date>.log.gz archives with Java's names over three days
// (testdata/rolling/sample.tree), each line in the sample's logFormat.
func TestPackagedSample_fileAppender(t *testing.T) {
	block, err := os.ReadFile(filepath.Join("testdata", "rolling", "sample-logging.yml"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	src := "storageType: memory\nhangingRepairTimeoutMins: 30\nincrementalRepair: false\nrepairIntensity: 0.9\n" +
		"repairParallelism: DATACENTER_AWARE\nrepairRunThreadCount: 15\n" +
		strings.ReplaceAll(string(block), "/var/log/cassandra-reaper", dir)
	root, err := yamldoc.Parse([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	cfg, warnings, err := config.FromYAML(root)
	if err != nil || len(warnings) != 0 {
		t.Fatalf("FromYAML: %v %v", warnings, err)
	}
	var mu sync.Mutex
	now := time.Time{}
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	set := func(s string) {
		v, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		now = v
		mu.Unlock()
	}
	set("2026-12-23T10:00:00Z")
	var console bytes.Buffer
	h, closer, err := logging.NewHandlerAt(cfg.Logging, &console, &console, clock, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(h).With(logging.LoggerAttr, "io.cassandrareaper.service.RepairRunner")
	for _, w := range [][2]string{
		{"2026-12-23T10:00:00Z", "day 1 first"}, {"2026-12-23T23:59:59.999Z", "day 1 last"},
		{"2026-12-24T00:00:00Z", "day 2 first"}, {"2026-12-24T12:00:00Z", "day 2 noon"},
		{"2026-12-25T00:30:00Z", "day 3 first"}, {"2026-12-25T01:00:00Z", "day 3 second"},
	} {
		set(w[0])
		log.Info(w[1])
	}
	slog.New(h).With(logging.LoggerAttr, "io.dropwizard.X").Info("below io.dropwizard's WARN")
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	if console.Len() != 0 {
		t.Errorf("console (threshold WARN): %q", console.String())
	}
	java, err := os.ReadFile(filepath.Join("testdata", "rolling", "sample.tree"))
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, l := range strings.Split(string(java), "\n") {
		if name, ok := strings.CutPrefix(l, "== "); ok {
			want = append(want, strings.Fields(name)[0])
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("files %v, Java's %v", got, want)
	}
	line := regexp.MustCompile(`^INFO   \[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}\] \[main\] \S+RepairRunner - (.+) $`)
	contents := map[string][]string{
		"reaper-2026-12-23.log.gz": {"day 1 first", "day 1 last"},
		"reaper-2026-12-24.log.gz": {"day 2 first", "day 2 noon"},
		"reaper.log":               {"day 3 first", "day 3 second"},
	}
	for name, msgs := range contents {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(name, ".gz") {
			z, err := gzip.NewReader(bytes.NewReader(b))
			if err != nil {
				t.Fatal(err)
			}
			if b, err = io.ReadAll(z); err != nil {
				t.Fatal(err)
			}
		}
		var got []string
		for _, l := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
			m := line.FindStringSubmatch(l)
			if m == nil {
				t.Errorf("%s: line %q is not in the sample's format", name, l)
				continue
			}
			got = append(got, m[1])
		}
		if !slices.Equal(got, msgs) {
			t.Errorf("%s holds %q, want %q", name, got, msgs)
		}
	}
}
