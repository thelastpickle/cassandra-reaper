package logging

import (
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeClock is a settable clock for the file sinks.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

// reports collects what a file sink reports.
type reports struct {
	mu    sync.Mutex
	lines []string
}

func (r *reports) add(s string) {
	r.mu.Lock()
	r.lines = append(r.lines, s)
	r.mu.Unlock()
}

func (r *reports) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.lines...)
}

// rollingScript is one testdata/rolling/<case>.script, replayed against a Go file sink.
type rollingScript struct {
	zone     *time.Location
	settings FileAppender
	setup    [][]string // pre, pregz and mkdir commands
	writes   []scriptWrite
	stop     bool
}

type scriptWrite struct {
	at  time.Time
	msg string
}

func readScript(t *testing.T, name string) rollingScript {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "rolling", name+".script"))
	if err != nil {
		t.Fatal(err)
	}
	s := rollingScript{zone: time.UTC, settings: FileAppender{Archive: true, ArchivedFileCount: 5}}
	for line := range strings.SplitSeq(string(b), "\n") {
		if z, ok := strings.CutPrefix(line, "# zone: "); ok {
			s.zone = mustZone(t, z)
		}
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cmd, rest, _ := strings.Cut(line, " ")
		switch cmd {
		case "set":
			k, v, _ := strings.Cut(rest, " ")
			setField(t, &s.settings, k, v)
		case "pre", "pregz", "mkdir":
			s.setup = append(s.setup, append([]string{cmd}, strings.Fields(rest)...))
		case "build":
		case "write":
			at, msg, _ := strings.Cut(rest, " ")
			s.writes = append(s.writes, scriptWrite{mustTime(t, at), msg})
		case "writen":
			f := strings.Fields(rest)
			at := mustTime(t, f[0])
			n, _ := strconv.Atoi(f[1])
			step, _ := strconv.Atoi(f[2])
			size, _ := strconv.Atoi(f[3])
			for i := range n {
				s.writes = append(s.writes, scriptWrite{at.Add(time.Duration(i*step) * time.Second), padDots(f[4]+"-"+strconv.Itoa(i), size-1)})
			}
		case "stop":
			s.stop = true
		default:
			t.Fatalf("%s: unknown command %q", name, cmd)
		}
	}
	return s
}

func padDots(s string, n int) string {
	return s + strings.Repeat(".", max(n-len(s), 0))
}

func setField(t *testing.T, f *FileAppender, k, v string) {
	t.Helper()
	sizes := map[string]int64{"1KiB": 1024, "100B": 100, "15B": 15, "25B": 25, "350B": 350}
	switch k {
	case "currentLogFilename":
		f.CurrentLogFilename = v
	case "archive":
		f.Archive = v == "true"
	case "archivedLogFilenamePattern":
		f.ArchivedLogFilenamePattern = v
	case "archivedFileCount":
		f.ArchivedFileCount, _ = strconv.Atoi(v)
	case "maxFileSize":
		f.MaxFileSize = sizes[v]
	case "totalSizeCap":
		f.TotalSizeCap = sizes[v]
	default:
		t.Fatalf("unknown field %s", k)
	}
}

// inDir returns f with its file names under dir, as Rolling.java resolves them.
func inDir(f FileAppender, dir string) FileAppender {
	if f.CurrentLogFilename != "" {
		f.CurrentLogFilename = filepath.Join(dir, f.CurrentLogFilename)
	}
	if f.ArchivedLogFilenamePattern != "" {
		f.ArchivedLogFilenamePattern = dir + "/" + f.ArchivedLogFilenamePattern
	}
	return f
}

func runSetup(t *testing.T, dir string, setup [][]string) {
	t.Helper()
	for _, c := range setup {
		p := filepath.Join(dir, c[1])
		if c[0] == "mkdir" {
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
			if len(c) > 2 {
				mode, _ := strconv.ParseUint(c[2], 8, 32)
				if err := os.Chmod(p, fs.FileMode(mode)); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(p, 0o755) })
			}
			continue
		}
		size, _ := strconv.Atoi(c[3])
		content := []byte(padDots("pre", size-1) + "\n")
		if c[0] == "pregz" {
			var b bytes.Buffer
			z := gzip.NewWriter(&b)
			_, _ = z.Write(content)
			_ = z.Close()
			content = b.Bytes()
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, content, 0o644); err != nil {
			t.Fatal(err)
		}
		mtime := mustTime(t, c[2])
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
}

// fileTree prints dir as Rolling.java prints its tree.
func fileTree(t *testing.T, dir string) string {
	t.Helper()
	var paths []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p != dir {
			paths = append(paths, p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(paths)
	var out strings.Builder
	for _, p := range paths {
		rel, _ := filepath.Rel(dir, p)
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if fi.IsDir() {
			fmt.Fprintf(&out, "== %s/\n", rel)
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case strings.HasSuffix(rel, ".gz"):
			fmt.Fprintf(&out, "== %s (gz)\n", rel)
			z, err := gzip.NewReader(bytes.NewReader(b))
			if err != nil {
				fmt.Fprintf(&out, "<not gzip: %v>\n", err)
				continue
			}
			c, err := io.ReadAll(z)
			if err != nil {
				t.Fatal(err)
			}
			out.Write(c)
		case strings.HasSuffix(rel, ".zip"):
			fmt.Fprintf(&out, "== %s (zip)\n", rel)
			z, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range z.File {
				fmt.Fprintf(&out, "-- %s\n", e.Name)
				r, err := e.Open()
				if err != nil {
					t.Fatal(err)
				}
				c, _ := io.ReadAll(r)
				_ = r.Close()
				out.Write(c)
			}
		default:
			fmt.Fprintf(&out, "== %s (%d bytes)\n", rel, len(b))
			out.Write(b)
		}
	}
	return out.String()
}

// javaTree reads a capture: the tree, and whether the appender started.
func javaTree(t *testing.T, name string) (tree, started string) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "rolling", name+".tree"))
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	i := strings.Index(s, "started: ")
	if i < 0 {
		t.Fatalf("%s.tree: no started line", name)
	}
	started, _, _ = strings.Cut(s[i+len("started: "):], "\n")
	return s[:i], started
}

// The captures where logback's appender does not start, or Java Reaper fails to start: Go
// refuses the appender, with this in its error.
var rollingRefused = map[string]string{
	"collision":     "repeats its names",
	"erroneous":     "Unknown periodicity type",
	"file-collides": "matches archivedLogFilenamePattern",
	"i-no-maxsize":  "maxFileSize must be specified",
	"i-padded":      "must contain %i", // Dropwizard's validation, which the capture skips: %3i is no "%i"
	"iso8601":       "'I' is not supported",
	"maxsize-no-i":  "must contain %i",
	"no-date":       "has no %d",
	"nopattern":     "must have archivedLogFilenamePattern",
	"unwritable":    "permission denied",
	"unknown-word":  "%x is not a file name conversion", // deviation: Java writes %PARSER_ERROR[x] into the names
}

// fixedZipEntry is the date in the fixed window's zip entry names: the wall clock's in Java.
var fixedZipEntry = regexp.MustCompile(`\d{4}-\d\d-\d\d_\d{4}`)

func TestFileSink_captures(t *testing.T) {
	scripts, err := filepath.Glob(filepath.Join("testdata", "rolling", "*.script"))
	if err != nil || len(scripts) < 40 {
		t.Fatalf("%d scripts, %v", len(scripts), err)
	}
	for _, file := range scripts {
		name := strings.TrimSuffix(filepath.Base(file), ".script")
		t.Run(name, func(t *testing.T) {
			sc := readScript(t, name)
			java, started := javaTree(t, name)
			dir := filepath.Join(t.TempDir(), "t")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			runSetup(t, dir, sc.setup)
			clock := &fakeClock{}
			if len(sc.writes) > 0 {
				clock.set(sc.writes[0].at)
			}
			var rep reports
			s, err := newFileSink(inDir(sc.settings, dir), clock.now, sc.zone, rep.add)
			if want, refused := rollingRefused[name]; refused {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("Java: started %s; Go: %v, want an error with %q", started, err, want)
				}
				return
			}
			if started != "true" {
				t.Fatalf("Java's appender did not start (%s); Go: %v", started, err)
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range sc.writes {
				clock.set(w.at)
				if _, err := s.Write([]byte(w.msg + "\n")); err != nil {
					t.Fatal(err)
				}
				s.wait()
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			got := fileTree(t, dir)
			if name == "fixed-zip" {
				got, java = fixedZipEntry.ReplaceAllString(got, "<date>"), fixedZipEntry.ReplaceAllString(java, "<date>")
			}
			if got != java {
				t.Errorf("Go's tree:\n%s\nJava's:\n%s", got, java)
			}
			if name == "unwritable-archive" {
				if r := rep.all(); len(r) != 1 || !strings.Contains(r[0], "permission denied") {
					t.Errorf("reports %q, want one rename failure", r)
				}
			} else if r := rep.all(); len(r) > 0 {
				t.Errorf("reports %q", r)
			}
		})
	}
}

// wait waits for the background jobs started so far (Rolling.java waits after each write).
func (s *fileSink) wait() {
	s.mu.Lock()
	last := s.last
	s.mu.Unlock()
	if last != nil {
		<-last
	}
}

// scanLines returns the lines of every file under dir, decompressed.
func scanLines(t *testing.T, dir string) map[string]int {
	t.Helper()
	seen := map[string]int{}
	sc := bufio.NewScanner(strings.NewReader(fileTree(t, dir)))
	for sc.Scan() {
		if l := sc.Text(); !strings.HasPrefix(l, "== ") && !strings.HasPrefix(l, "-- ") {
			seen[l]++
		}
	}
	return seen
}

// fileAppender is a file appender printing the message alone.
func fileAppender(threshold slog.Level, f FileAppender) Appender {
	return Appender{Type: "file", Threshold: threshold, LogFormat: "%msg%n", TimeZone: time.UTC, File: &f}
}

// Many goroutines write through two root appenders and a logger's appender of one file while
// the clock crosses days and the file fills: every line lands whole, in exactly one file, as
// many times as it has appenders (Review Focus 3).
func TestFileSink_concurrent(t *testing.T) {
	dir := t.TempDir()
	settings := FileAppender{CurrentLogFilename: filepath.Join(dir, "reaper.log"), Archive: true,
		ArchivedLogFilenamePattern: filepath.Join(dir, "reaper-%d.%i.log.gz"), ArchivedFileCount: 0, MaxFileSize: 2048}
	cfg := Config{Level: slog.LevelInfo,
		Loggers:   []LoggerConfig{{Name: "x", Level: slog.LevelInfo, Appenders: []Appender{fileAppender(LevelAll, settings)}}},
		Appenders: []Appender{fileAppender(LevelAll, settings), fileAppender(slog.LevelError, settings)}}
	clock := &fakeClock{t: mustTime(t, "2026-12-20T00:00:00Z")}
	var stderr bytes.Buffer
	h, closer, err := newHandlerAt(cfg, io.Discard, &stderr, appenderFormatter, clock.now, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	root, x := slog.New(h), slog.New(h).With(LoggerAttr, "x")
	const writers, each = 8, 300
	done := make(chan struct{})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			clock.set(clock.now().Add(time.Hour))
			time.Sleep(50 * time.Microsecond)
		}
	}()
	var wg sync.WaitGroup
	for g := range writers {
		wg.Go(func() {
			for i := range each {
				msg := fmt.Sprintf("g%d-%d-%s", g, i, strings.Repeat("x", 40))
				switch i % 3 {
				case 0:
					root.Info(msg + "-root")
				case 1:
					root.Error(msg + "-error")
				default:
					x.Info(msg + "-x")
				}
			}
		})
	}
	wg.Wait()
	close(done)
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	if stderr.Len() > 0 {
		t.Errorf("stderr: %s", stderr.String())
	}
	seen := scanLines(t, dir)
	line := regexp.MustCompile(`^g\d-\d+-x{40}-(root|error|x)$`)
	total := 0
	for l, n := range seen {
		if !line.MatchString(l) {
			t.Errorf("torn line %q", l)
			continue
		}
		want := 1
		if strings.HasSuffix(l, "-error") {
			want = 2
		}
		if n != want {
			t.Errorf("%q written %d times, want %d", l, n, want)
		}
		total++
	}
	if total != writers*each {
		t.Errorf("%d lines, want %d", total, writers*each)
	}
	if tmp, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(tmp) > 0 {
		t.Errorf("Close left %v", tmp)
	}
}

// Close waits for the compression, closes the file, can be called again; a write after it
// is an error (Review Focus 4).
func TestFileSink_close(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: mustTime(t, "2026-12-24T10:00:00Z")}
	settings := FileAppender{CurrentLogFilename: filepath.Join(dir, "reaper.log"), Archive: true,
		ArchivedLogFilenamePattern: filepath.Join(dir, "reaper-%d.log.gz"), ArchivedFileCount: 5}
	h, closer, err := newHandlerAt(Config{Level: slog.LevelInfo, Appenders: []Appender{fileAppender(LevelAll, settings)}},
		io.Discard, io.Discard, appenderFormatter, clock.now, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(h)
	log.Info(strings.Repeat("a", 1<<20))
	clock.set(mustTime(t, "2026-12-25T10:00:00Z"))
	log.Info("b")
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := closer.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	want := "== reaper-2026-12-24.log.gz (gz)\n" + strings.Repeat("a", 1<<20) + "\n== reaper.log (2 bytes)\nb\n"
	if got := fileTree(t, dir); got != want {
		t.Errorf("tree after Close: %.200q", got)
	}
	r := slog.NewRecord(time.Time{}, slog.LevelInfo, "late", 0)
	if err := h.Handle(context.Background(), r); !errors.Is(err, errClosed) {
		t.Errorf("Handle after Close = %v, want errClosed", err)
	}
}

// A rollover that cannot rename keeps writing to the active file and reports once, to the
// handler's stderr (Review Focus 5).
func TestFileSink_rolloverFailure(t *testing.T) {
	dir := t.TempDir()
	ro := filepath.Join(dir, "ro")
	if err := os.Mkdir(ro, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(ro, 0o755) })
	clock := &fakeClock{t: mustTime(t, "2026-12-23T10:00:00Z")}
	settings := FileAppender{CurrentLogFilename: filepath.Join(dir, "reaper.log"), Archive: true,
		ArchivedLogFilenamePattern: filepath.Join(ro, "reaper-%d.log"), ArchivedFileCount: 5}
	console := Appender{Type: "console", Threshold: LevelAll, LogFormat: "%msg%n", TimeZone: time.UTC, Target: "stdout"}
	var stdout, stderr bytes.Buffer
	h, closer, err := newHandlerAt(Config{Level: slog.LevelInfo, Appenders: []Appender{fileAppender(LevelAll, settings), console}},
		&stdout, &stderr, appenderFormatter, clock.now, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(h)
	for _, d := range []string{"23", "24", "25"} {
		clock.set(mustTime(t, "2026-12-"+d+"T10:00:00Z"))
		log.Info("day " + d)
	}
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	if got := fileTree(t, dir); got != "== reaper.log (21 bytes)\nday 23\nday 24\nday 25\n== ro/\n" {
		t.Errorf("tree %q", got)
	}
	if n := strings.Count(stderr.String(), "\n"); n != 1 || !strings.Contains(stderr.String(), "cannot roll") {
		t.Errorf("stderr %q, want one report", stderr.String())
	}
	if stdout.String() != "day 23\nday 24\nday 25\n" {
		t.Errorf("stdout %q", stdout.String())
	}
}

// A file that cannot be reopened after a rollover: the write fails, is reported once, and the
// next write opens the file again once it can.
func TestFileSink_reopenFailure(t *testing.T) {
	dir := t.TempDir()
	logs := filepath.Join(dir, "logs")
	clock := &fakeClock{t: mustTime(t, "2026-12-23T10:00:00Z")}
	var rep reports
	s, err := newFileSink(FileAppender{Archive: true, ArchivedLogFilenamePattern: filepath.Join(logs, "reaper-%d.log"), ArchivedFileCount: 5},
		clock.now, time.UTC, rep.add)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(logs, 0o755); _ = s.Close() })
	if _, err := s.Write([]byte("a\n")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(logs, 0o555); err != nil {
		t.Fatal(err)
	}
	clock.set(mustTime(t, "2026-12-24T10:00:00Z"))
	for range 2 {
		if _, err := s.Write([]byte("b\n")); err == nil {
			t.Error("a write to a file that cannot be opened: no error")
		}
	}
	if r := rep.all(); len(r) != 2 || !strings.Contains(r[0], "cannot roll") || !strings.Contains(r[1], "cannot write") {
		t.Errorf("reports %q, want the rollover and one write failure", r)
	}
	if err := os.Chmod(logs, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("c\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("d\n")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	want := "== logs/\n== logs/reaper-2026-12-23.log (2 bytes)\na\n== logs/reaper-2026-12-24.log (4 bytes)\nc\nd\n"
	if got := fileTree(t, dir); got != want {
		t.Errorf("tree %q", got)
	}
}

// An archive that exists already is left alone, and so is the file that would have replaced it
// (GZCompressionStrategy); Go reports it.
func TestFileSink_archiveExists(t *testing.T) {
	dir := t.TempDir()
	runSetup(t, dir, [][]string{{"pregz", "reaper-2026-12-23.log.gz", "2026-12-23T08:00:00Z", "10"}, {"pre", "reaper.log", "2026-12-23T09:00:00Z", "10"}})
	clock := &fakeClock{t: mustTime(t, "2026-12-24T10:00:00Z")}
	var rep reports
	s, err := newFileSink(inDir(FileAppender{CurrentLogFilename: "reaper.log", Archive: true, ArchivedLogFilenamePattern: "reaper-%d.log.gz", ArchivedFileCount: 5}, dir),
		clock.now, time.UTC, rep.add)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("new\n")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if r := rep.all(); len(r) != 1 || !strings.Contains(r[0], "exists already") {
		t.Errorf("reports %q", r)
	}
	tmp, _ := filepath.Glob(filepath.Join(dir, "reaper-2026-12-23.log*.tmp"))
	if len(tmp) != 1 {
		t.Fatalf("the renamed file: %v", tmp)
	}
	if b, _ := os.ReadFile(tmp[0]); string(b) != "pre......\n" {
		t.Errorf("%s holds %q", tmp[0], b)
	}
}

// Nothing is pruned at start: only rollovers clean up (cleanHistoryOnStart is false).
func TestFileSink_noCleanAtStart(t *testing.T) {
	dir := t.TempDir()
	runSetup(t, dir, [][]string{{"pre", "reaper-2026-11-01.log", "2026-11-01T08:00:00Z", "10"}, {"pre", "reaper.log", "2026-12-25T08:00:00Z", "10"}})
	clock := &fakeClock{t: mustTime(t, "2026-12-25T10:00:00Z")}
	s, err := newFileSink(inDir(FileAppender{CurrentLogFilename: "reaper.log", Archive: true, ArchivedLogFilenamePattern: "reaper-%d.log", ArchivedFileCount: 1}, dir),
		clock.now, time.UTC, func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("x\n")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := fileTree(t, dir); got != "== reaper-2026-11-01.log (10 bytes)\npre......\n== reaper.log (12 bytes)\npre......\nx\n" {
		t.Errorf("tree %q", got)
	}
}

func TestFileSink_refused(t *testing.T) {
	dir := t.TempDir()
	runSetup(t, dir, [][]string{{"pre", "reaper2026-12-25.0.log", "2026-12-25T08:00:00Z", "10"}})
	for _, c := range []struct {
		f    FileAppender
		want string
	}{
		{FileAppender{Archive: true, ArchivedLogFilenamePattern: "r-%i.log", MaxFileSize: 10}, "needs currentLogFilename"},
		{FileAppender{CurrentLogFilename: "r.log", Archive: true, ArchivedLogFilenamePattern: "r-%-2d-%i.log", MaxFileSize: 10}, "has a date but no %d"},
		{FileAppender{CurrentLogFilename: "r.log", Archive: true, ArchivedLogFilenamePattern: "r-%i-%3i.log.zip", MaxFileSize: 10}, "zip entries"},
		{FileAppender{CurrentLogFilename: "r.log", Archive: true, ArchivedLogFilenamePattern: "r-%i-%x.log.zip", MaxFileSize: 10}, "%x is not"},
		{FileAppender{CurrentLogFilename: "r.log", Archive: true, ArchivedLogFilenamePattern: "r-%i.%d{x}.log", MaxFileSize: 10}, "'x' otherwise"},
		{FileAppender{CurrentLogFilename: "r.log", Archive: true, ArchivedLogFilenamePattern: "r[-%d.%i.log", MaxFileSize: 10}, "regular expression"},
		{FileAppender{CurrentLogFilename: "r.log", Archive: true, ArchivedLogFilenamePattern: "r(-%d.log"}, "regular expression"},
		{FileAppender{CurrentLogFilename: "reaper.log", Archive: true, ArchivedLogFilenamePattern: "reaper(%d).%i.log", MaxFileSize: 10}, "has no index"},
		{FileAppender{Archive: false}, "currentLogFilename can only be null"},
		{FileAppender{CurrentLogFilename: "r.log", Archive: true, ArchivedLogFilenamePattern: "r-%i.log", MaxFileSize: 10, TotalSizeCap: 10}, "totalSizeCap has no effect"},
	} {
		at := func() time.Time { return mustTime(t, "2026-12-25T10:00:00Z") }
		_, err := newFileSink(inDir(c.f, dir), at, time.UTC, func(string) {})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%+v: %v, want %q", c.f, err, c.want)
		}
	}
}

// RenameUtil.renameByCopying, used across file systems.
func TestCopyFile(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	if err := os.WriteFile(src, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := copyFile(src, dst); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(dst); string(b) != "x" || exists(src) {
		t.Errorf("dst %q, src still there: %v", b, exists(src))
	}
	if err := copyFile(src, dst); err == nil {
		t.Error("a missing source: no error")
	}
	if err := renameFile(dst, dst); err != nil {
		t.Errorf("renaming a file to itself: %v", err)
	}
	if err := renameFile(src, dst); !errors.Is(err, errNoSource) {
		t.Errorf("renaming a missing file: %v", err)
	}
}

// TimeBasedArchiveRemover.computeParentCleaningFlag: a '/' in the primary %d's pattern, or in a
// literal after the first %d.
func TestParentClean(t *testing.T) {
	for p, want := range map[string]bool{
		"logs/r-%d.log": false, "r-%d.log": false, "r-%d{yyyy/MM}.log": true, "r-%d/x.log": true,
		"%d{yyyy,aux}/r-%d.log": true, "logs/%d{yyyy,aux}-r-%d.log": false,
	} {
		if got := parentClean(mustPattern(t, p, time.UTC)); got != want {
			t.Errorf("%s: %v, want %v", p, got, want)
		}
	}
	dir := t.TempDir()
	deep := filepath.Join(dir, "a", "b", "c", "d")
	if err := os.MkdirAll(deep, 0o755); err != nil {
		t.Fatal(err)
	}
	removeEmptyDirs(deep)
	if exists(filepath.Join(dir, "a", "b")) || !exists(filepath.Join(dir, "a")) {
		t.Error("removeEmptyDirs: want d, c and b removed, a kept")
	}
	full := filepath.Join(dir, "full")
	if err := os.MkdirAll(full, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(full, "f"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	removeEmptyDirs(full)
	if !exists(full) {
		t.Error("removeEmptyDirs removed a directory holding a file")
	}
}
