package logging

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// File appenders: Dropwizard 5.0.2's FileAppenderFactory over logback-core 1.5.34's
// FileAppender and RollingFileAppender. FileAppenderFactory.buildAppender picks the policy:
//   - archive false: one file in append mode, never rolled;
//   - maxFileSize set and no "%d" in the pattern: the fixed window (FixedWindowRollingPolicy,
//     indexes 1 to archivedFileCount, at most 21, rolled by SizeBasedTriggeringPolicy);
//   - no maxFileSize: time based (TimeBasedRollingPolicy, maxHistory archivedFileCount);
//   - maxFileSize and %d: size and time (SizeAndTimeBasedRollingPolicy, %i from 0 each period).
// Each write checks for a rollover first, then writes to the active file. Compression and the
// clean-up of old archives run in the background, one job after the other, as logback runs
// them on its executors (logback runs the two at once); Close waits for them.

// Rolling policies.
type policy int

const (
	policyNone policy = iota
	policyFixed
	policyTime
	policySizeTime
)

// Logback's limits.
const (
	maxWindow           = 20                  // FixedWindowRollingPolicy.MAX_WINDOW_SIZE: indexes 1 to 21
	inactivityTolerance = 32 * 24 * time.Hour // TimeBasedArchiveRemover.INACTIVITY_TOLERANCE_IN_MILLIS
	maxInactivePeriods  = 14 * 24             // MAX_VALUE_FOR_INACTIVITY_PERIODS
	fixedZipDatePattern = "%d{yyyy-MM-dd_HHmm}"
)

// fileSink writes one file appender's file and rolls it.
type fileSink struct {
	mu     sync.Mutex
	f      *os.File
	active string // the active file
	size   int64  // its length: logback's length counter, or the file's length for the fixed window
	closed bool
	clock  func() time.Time
	report func(string) // writes a line to the handler's stderr, never through the logger
	// rollFailed and writeFailed: a failure was reported; the next success reports again.
	rollFailed, writeFailed bool

	policy       policy
	raw          string           // currentLogFilename, "" for none
	pattern      *fileNamePattern // the archives' names
	plain        *fileNamePattern // the same without the compression suffix
	zipEntry     *fileNamePattern // the fixed window's zip entry names
	compression  string           // "", "gz" or "zip"
	maxSize      int64
	maxIndex     int // the fixed window's
	maxHistory   int // periods kept; 0 keeps every archive
	totalSizeCap int64
	parentClean  bool // the archives' date makes directories: empty ones are removed

	periodDate time.Time // a time in the current period (dateInCurrentPeriod)
	nextCheck  time.Time // the start of the next period
	counter    int       // the current period's %i

	last          chan struct{} // closed when the last background job ends; nil for none
	lastHeartBeat time.Time     // the last clean-up's time, read and written by the jobs only
}

// validateFile runs FileAppenderFactory's @ValidationMethods, with Dropwizard's messages.
// Dropwizard runs them for the root appenders only: logger objects are bound without Bean
// Validation, and logback then fails or drops their lines (CFG-11).
func validateFile(f FileAppender) error {
	pattern, hasMax := f.ArchivedLogFilenamePattern, f.MaxFileSize > 0
	switch {
	case f.Archive && f.TotalSizeCap > 0 && hasMax && !strings.Contains(pattern, "%d"):
		return errors.New("totalSizeCap has no effect when using maxFileSize and an archivedLogFilenamePattern without %d, " +
			"as archivedFileCount implicitly controls the total size cap")
	case f.Archive && pattern == "":
		return errors.New("must have archivedLogFilenamePattern if archive is true")
	case f.Archive && hasMax && !strings.Contains(pattern, "%i"):
		return errors.New("when specifying maxFileSize, archivedLogFilenamePattern must contain %i")
	case f.Archive && strings.Contains(pattern, "%i") && !hasMax:
		return errors.New("when archivedLogFilenamePattern contains %i, maxFileSize must be specified")
	case !f.Archive && f.CurrentLogFilename == "":
		return errors.New("currentLogFilename can only be null when archiving is enabled")
	}
	return nil
}

// newFileSink opens a's file as logback starts its appender, at the clock's time, in the system
// zone local. Where logback's appender fails to start (and its lines are lost) or Java Reaper
// fails to start, it returns an error.
func newFileSink(a FileAppender, clock func() time.Time, local *time.Location, report func(string)) (*fileSink, error) {
	if err := validateFile(a); err != nil {
		return nil, err
	}
	s := &fileSink{clock: clock, report: report, raw: javaTrim(a.CurrentLogFilename), maxSize: a.MaxFileSize,
		maxHistory: a.ArchivedFileCount, totalSizeCap: a.TotalSizeCap}
	if !a.Archive {
		s.active = s.raw
		return s, s.open()
	}
	patternText, _ := withXZAsGZ(a.ArchivedLogFilenamePattern)
	p, err := parseFileNamePattern(patternText, local)
	if err != nil {
		return nil, fmt.Errorf("archivedLogFilenamePattern: %w", err)
	}
	s.pattern, s.plain, s.compression = p, p.withoutCompression(), p.compression()
	switch {
	case a.MaxFileSize > 0 && !strings.Contains(patternText, "%d"):
		err = s.startFixed(a, local)
	case a.MaxFileSize > 0:
		s.policy = policySizeTime
		err = s.startTime()
	default:
		s.policy = policyTime
		err = s.startTime()
	}
	if err != nil {
		return nil, err
	}
	if s.raw != "" {
		// RollingFileAppender.checkForFileAndPatternCollisions
		collides, err := p.matches(s.raw)
		if err != nil {
			return nil, err
		}
		if collides {
			return nil, fmt.Errorf("currentLogFilename %s matches archivedLogFilenamePattern: logback refuses the appender and its lines are lost", s.raw)
		}
	}
	return s, s.open()
}

// startFixed is FixedWindowRollingPolicy.start.
func (s *fileSink) startFixed(a FileAppender, local *time.Location) error {
	s.policy = policyFixed
	if s.raw == "" {
		return errors.New("the fixed window (maxFileSize without %d in archivedLogFilenamePattern) needs currentLogFilename: Java Reaper fails to start without it")
	}
	if s.pattern.hasDate() {
		return fmt.Errorf("archivedLogFilenamePattern %q has a date but no %%d: logback fails at the first rollover", s.pattern.pattern)
	}
	s.maxIndex = min(max(a.ArchivedFileCount, 1), 1+maxWindow)
	if s.compression == "zip" {
		stem := s.pattern.pattern[strings.LastIndexByte(s.pattern.pattern, '/')+1:]
		z, err := parseFileNamePattern(strings.ReplaceAll(stem, "%i", fixedZipDatePattern), local)
		if err != nil {
			return fmt.Errorf("archivedLogFilenamePattern: %w", err)
		}
		if z.hasIndex() {
			return fmt.Errorf("archivedLogFilenamePattern %q: logback fails to name the zip entries of a %%i with a format modifier", s.pattern.pattern)
		}
		s.zipEntry = z
	}
	s.active = s.raw
	return nil
}

// startTime is TimeBasedRollingPolicy.start with its triggering policy's: the current period is
// the existing active file's (its last modification), else the clock's; the size and time
// policy continues the period's %i after its highest archive.
func (s *fileSink) startTime() error {
	// validateFile has checked that the size and time policy has a %i, and the time policy none.
	if err := s.pattern.checkTimeBased(); err != nil {
		return err
	}
	s.parentClean = parentClean(s.pattern)
	s.periodDate = time.UnixMilli(s.clock().UnixMilli())
	if s.raw != "" {
		if fi, err := os.Stat(s.raw); err == nil && !fi.IsDir() {
			s.periodDate = time.UnixMilli(fi.ModTime().UnixMilli())
		}
	}
	s.nextCheck = s.pattern.nextPeriod(s.periodDate)
	if s.policy == policySizeTime {
		if err := s.highestCounter(); err != nil {
			return err
		}
	}
	s.active = s.activeName()
	return nil
}

// highestCounter is SizeAndTimeBasedFileNamingAndTriggeringPolicy.computeCurrentPeriodsHighestCounterValue.
func (s *fileSink) highestCounter() error {
	files, err := s.filesInPeriod(s.periodDate, filepath.Dir(s.plain.name(s.periodDate, 0)))
	if err != nil || len(files) == 0 {
		return err
	}
	s.counter = files[0].index
	if s.raw != "" || s.compression != "" {
		s.counter++
	}
	return nil
}

// activeName is the active file: currentLogFilename, else the current period's name.
func (s *fileSink) activeName() string {
	if s.raw != "" {
		return s.raw
	}
	return s.plain.name(s.periodDate, s.counter)
}

// open opens the active file in append mode, creating its parent directories
// (FileAppender.openFile), and reads its length.
func (s *fileSink) open() error {
	if err := os.MkdirAll(filepath.Dir(s.active), 0o755); err != nil { //nolint:gosec // G301: as logback's mkdirs makes them, under the umask
		return fmt.Errorf("cannot create the log file's directory: %w", err)
	}
	f, err := os.OpenFile(s.active, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644) //nolint:gosec // G302, G304: the configured log file, as readable as logback writes it
	if err != nil {
		return fmt.Errorf("cannot open the log file: %w", err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot read the log file: %w", err)
	}
	s.f, s.size = f, fi.Size()
	return nil
}

// errClosed is a write after Close.
var errClosed = errors.New("logging: the log file is closed")

// Write rolls the file if the record is the first of a new period or the file is full, then
// writes b to the active file.
func (s *fileSink) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, errClosed
	}
	if elapsed, ok := s.triggered(); ok {
		s.rollover(elapsed)
	}
	if s.f == nil { // a reopen failed: try again
		if err := s.open(); err != nil {
			s.writeFailure(err)
			return 0, err
		}
	}
	n, err := s.f.Write(b)
	s.size += int64(n)
	if err != nil {
		s.writeFailure(err)
		return n, err
	}
	s.writeFailed = false
	return n, nil
}

// writeFailure reports a write failure once, until a write works again.
func (s *fileSink) writeFailure(err error) {
	if !s.writeFailed {
		s.writeFailed = true
		s.report(fmt.Sprintf("logging: cannot write %s: %v", s.active, err))
	}
}

// rollFailure reports a rollover failure once, until a rollover works again.
func (s *fileSink) rollFailure(err error) {
	if !s.rollFailed {
		s.rollFailed = true
		s.report(fmt.Sprintf("logging: cannot roll %s over: %v", s.active, err))
	}
}

// triggered is the triggering policy's isTriggeringEvent: whether to roll now, and the name the
// active file's content gets (without the compression suffix) for the time policies.
func (s *fileSink) triggered() (string, bool) {
	switch s.policy {
	case policyFixed:
		return "", s.size >= s.maxSize
	case policyTime, policySizeTime:
		now := time.UnixMilli(s.clock().UnixMilli())
		if !now.Before(s.nextCheck) {
			s.nextCheck = s.pattern.nextPeriod(now)
			elapsed := s.plain.name(s.periodDate, s.counter)
			s.counter, s.periodDate, s.size = 0, now, 0
			return elapsed, true
		}
		if s.policy == policySizeTime && s.size >= s.maxSize {
			elapsed := s.plain.name(s.periodDate, s.counter)
			s.counter++
			s.size = 0
			return elapsed, true
		}
	}
	return "", false
}

// rollover is RollingFileAppender.rollover: close the active file, roll it, open the next one.
// A failure is reported and the writes go on to the active file, as in logback.
func (s *fileSink) rollover(elapsed string) {
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
	var err error
	if s.policy == policyFixed {
		err = s.rollFixed()
	} else {
		err = s.rollTime(elapsed)
	}
	s.active = s.activeName()
	if oerr := s.open(); oerr != nil {
		err = errors.Join(err, oerr)
	}
	if err != nil {
		s.rollFailure(err)
		return
	}
	s.rollFailed = false
}

// rollFixed is FixedWindowRollingPolicy.rollover: drop the last index, shift the others up,
// then the active file becomes index 1, compressed when the pattern says so.
func (s *fileSink) rollFixed() error {
	name := func(i int) string { return s.pattern.name(time.Time{}, i) }
	_ = os.Remove(name(s.maxIndex))
	var errs []error
	for i := s.maxIndex - 1; i >= 1; i-- {
		if exists(name(i)) {
			errs = append(errs, renameFile(name(i), name(i+1)))
		}
	}
	switch s.compression {
	case "":
		errs = append(errs, renameFile(s.raw, name(1)))
	case "gz":
		errs = append(errs, compressFile("gz", s.raw, name(1), ""))
	default:
		errs = append(errs, compressFile("zip", s.raw, name(1), s.zipEntry.name(s.clock(), 0)))
	}
	return errors.Join(errs...)
}

// rollTime is TimeBasedRollingPolicy.rollover: the active file becomes the elapsed period's
// archive (renamed, then compressed in the background), then old archives are cleaned up. A
// file to rename that is gone is logback's RolloverFailure, which skips the rest; a rename that
// fails is reported and the rest goes on, as in logback.
func (s *fileSink) rollTime(elapsed string) error {
	var compress func() error
	var failed error
	switch {
	case s.compression == "" && s.raw != "":
		failed = renameFile(s.raw, elapsed)
	case s.compression != "":
		src := elapsed
		if s.raw != "" {
			src = elapsed + strconv.FormatInt(time.Now().UnixNano(), 10) + ".tmp"
			failed = renameFile(s.raw, src)
		}
		if failed == nil {
			mode, entry := s.compression, filepath.Base(elapsed)
			compress = func() error { return compressFile(mode, src, elapsed, entry) }
		}
	}
	if errors.Is(failed, errNoSource) {
		return failed
	}
	now := s.periodDate
	clean := s.maxHistory != 0
	s.background(func() {
		if compress != nil {
			if err := compress(); err != nil {
				s.report(fmt.Sprintf("logging: cannot compress %s: %v", elapsed, err))
			}
		}
		if clean {
			for _, err := range s.clean(now) {
				s.report("logging: cannot remove an old log archive: " + err.Error())
			}
		}
	})
	return failed
}

// background runs job after the previous one.
func (s *fileSink) background(job func()) {
	prev, done := s.last, make(chan struct{})
	s.last = done
	go func() {
		defer close(done)
		if prev != nil {
			<-prev
		}
		job()
	}()
}

// exists reports whether a file (or anything) is at name.
func exists(name string) bool {
	_, err := os.Lstat(name)
	return err == nil
}

// renameFile is RenameUtil.rename: create the target's directories, rename, and copy across
// file systems.
func renameFile(src, dst string) error {
	if src == dst {
		return nil
	}
	if !exists(src) {
		return fmt.Errorf("the file %s %w", src, errNoSource)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil { //nolint:gosec // G301: as logback's mkdirs makes them, under the umask
		return err
	}
	err := os.Rename(src, dst)
	if errors.Is(err, syscall.EXDEV) {
		return copyFile(src, dst)
	}
	return err
}

// copyFile is RenameUtil.renameByCopying.
func copyFile(src, dst string) error {
	b, err := os.ReadFile(src) //nolint:gosec // G304: the configured log file
	if err != nil {
		return err
	}
	if err := os.WriteFile(dst, b, 0o644); err != nil { //nolint:gosec // G306: an archive, as readable as logback writes it
		return err
	}
	return os.Remove(src)
}

// archive is one archive of a period, with its %i (-1 for none).
type archive struct {
	name  string
	index int
}

// filesInPeriod is getFilesInPeriod: the archives of t's period, highest %i first. dir is
// where the size and time policy looks (ignored by the time policy, which has one name).
func (s *fileSink) filesInPeriod(t time.Time, dir string) ([]archive, error) {
	if s.policy == policyTime {
		name := s.pattern.name(t, 0)
		if fi, err := os.Stat(name); err == nil && fi.Mode().IsRegular() {
			return []archive{{name, -1}}, nil
		}
		return nil, nil
	}
	re, err := s.pattern.stemRegex(t)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil //nolint:nilerr // FileFilterUtil: a directory that is not there holds nothing
	}
	var out []archive
	for _, e := range entries {
		m := re.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		i, err := strconv.Atoi(m[1])
		if err != nil {
			return nil, fmt.Errorf("archivedLogFilenamePattern %q: the archive %s has no index where logback reads it", s.pattern.pattern, e.Name())
		}
		out = append(out, archive{filepath.Join(dir, e.Name()), i})
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].index > out[b].index })
	return out, nil
}

// clean is TimeBasedArchiveRemover's ArchiveRemoverRunnable at now (the rollover's time):
// delete the archives of the periods past maxHistory that elapsed since the last clean-up (the
// 32 days before the first), then the oldest ones over totalSizeCap.
func (s *fileSink) clean(now time.Time) []error {
	var n int64
	if s.lastHeartBeat.IsZero() {
		n = min(s.pattern.periodBarriersCrossed(now, now.Add(inactivityTolerance)), maxInactivePeriods)
	} else {
		n = s.pattern.periodBarriersCrossed(s.lastHeartBeat, now)
	}
	s.lastHeartBeat = now
	var errs []error
	for i := range int(n) {
		errs = append(errs, s.cleanPeriod(s.pattern.endOfNextNthPeriod(now, -s.maxHistory-1-i))...)
	}
	if s.totalSizeCap > 0 {
		errs = append(errs, s.capTotalSize(now)...)
	}
	return errs
}

// cleanPeriod deletes t's period's archives, and the directories they leave empty.
func (s *fileSink) cleanPeriod(t time.Time) []error {
	files, err := s.periodFiles(t)
	if err != nil {
		return []error{err}
	}
	var errs []error
	for _, f := range files {
		if err := os.Remove(f.name); err != nil {
			errs = append(errs, err)
		}
	}
	if s.parentClean && len(files) > 0 {
		removeEmptyDirs(filepath.Dir(files[0].name))
	}
	return errs
}

func (s *fileSink) periodFiles(t time.Time) ([]archive, error) {
	return s.filesInPeriod(t, filepath.Dir(s.pattern.name(t, 0)))
}

// capTotalSize is TimeBasedArchiveRemover.capTotalSize: from the current period back over
// maxHistory periods, newest first, every archive past totalSizeCap is deleted.
func (s *fileSink) capTotalSize(now time.Time) []error {
	var total int64
	var errs []error
	for offset := range s.maxHistory {
		files, err := s.periodFiles(s.pattern.endOfNextNthPeriod(now, -offset))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, f := range files {
			fi, err := os.Stat(f.name)
			if err != nil {
				continue
			}
			total += fi.Size()
			if total > s.totalSizeCap {
				if err := os.Remove(f.name); err != nil {
					errs = append(errs, err)
				}
			}
		}
	}
	return errs
}

// parentClean is TimeBasedArchiveRemover.computeParentCleaningFlag: whether the archives' date
// puts them in directories of their own.
func parentClean(p *fileNamePattern) bool {
	if strings.Contains(p.parts[p.primary].datePattern, "/") {
		return true
	}
	seen := false
	for _, part := range p.parts {
		seen = seen || part.kind == partDate
		if seen && part.kind == partLiteral && strings.Contains(part.lit, "/") {
			return true
		}
	}
	return false
}

// removeEmptyDirs is removeFolderIfEmpty: dir and up to two parents, while empty.
func removeEmptyDirs(dir string) {
	for range 3 {
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) > 0 || os.Remove(dir) != nil {
			return
		}
		dir = filepath.Dir(dir)
	}
}

// Close closes the active file, after the background jobs end. It may be called again.
func (s *fileSink) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	var err error
	if s.f != nil {
		err = s.f.Close()
		s.f = nil
	}
	last := s.last
	s.mu.Unlock()
	if last != nil {
		<-last
	}
	if err != nil {
		return fmt.Errorf("logging: closing %s: %w", s.active, err)
	}
	return nil
}
