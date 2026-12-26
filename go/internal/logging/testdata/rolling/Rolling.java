// Captures what Dropwizard 5.0.2's FileAppenderFactory (logback-core 1.5.34) leaves on disk.
//
// Run with: java -Duser.timezone=<zone> -cp <cassandra-reaper jar> Rolling.java <case>.script <dir>
// capture.sh runs every case and writes <case>.tree.
//
// A script holds one command per line ("#" starts a comment; "# zone: <id>" is read by capture.sh):
//   set <field> <value>          a FileAppenderFactory field: currentLogFilename, archive,
//                                archivedLogFilenamePattern, archivedFileCount, maxFileSize, totalSizeCap
//                                (sizes in Dropwizard's text, 1KiB); file names are relative to <dir>
//   pre <path> <mtime> <size>    a file of size bytes ("pre" and dots, then a newline), last modified at mtime
//   pregz <path> <mtime> <size>  the same content, gzipped
//   mkdir <path> [mode]          a directory, with an octal mode
//   build                        builds the appender as FileAppenderFactory.build does, without the async
//                                wrapper, with the layout %msg%n; the clock starts at the first write's time
//   write <time> <text>          one record, its message text
//   writen <time> <count> <seconds> <size> <tag>
//                                count records seconds apart, each size bytes with its newline:
//                                "<tag>-<i>" and dots
//   stop                         stops the appender
//
// The clock: the time-based policies read setCurrentTime, set before each write; the start of the
// period is computed again for the first write's time, as start() computes it (the existing active
// file's last-modified time wins). The fixed window's size check, which logback gates to once a
// minute of wall time, is opened for every write. Compression and clean-up run one after the other
// and are waited for after each write: compression first, then the clean-up (logback runs them on
// two executors at once).
//
// Output: every file and directory under <dir>, sorted: "== <path> (<size> bytes)" then the content
// for plain files, "(gz)" and the decompressed content for .gz, "(zip)" and "-- <entry>" with each
// entry's content for .zip; "started: <bool>"; then logback's WARN and ERROR statuses, with <dir>
// written $DIR.

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.PatternLayout;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.OutputStreamAppender;
import ch.qos.logback.core.encoder.LayoutWrappingEncoder;
import ch.qos.logback.core.rolling.RollingFileAppender;
import ch.qos.logback.core.rolling.SizeBasedTriggeringPolicy;
import ch.qos.logback.core.rolling.TimeBasedFileNamingAndTriggeringPolicy;
import ch.qos.logback.core.rolling.TimeBasedRollingPolicy;
import ch.qos.logback.core.rolling.helper.ArchiveRemover;
import ch.qos.logback.core.rolling.helper.FileNamePattern;
import ch.qos.logback.core.status.Status;
import ch.qos.logback.core.util.Duration;
import ch.qos.logback.core.util.SimpleInvocationGate;
import io.dropwizard.logging.common.FileAppenderFactory;
import io.dropwizard.util.DataSize;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class Rolling {
  static Path dir;
  static LoggerContext ctx = new LoggerContext();
  static FileAppenderFactory<ILoggingEvent> factory = new FileAppenderFactory<>();
  static OutputStreamAppender<ILoggingEvent> appender;
  static StringBuilder out = new StringBuilder();
  static boolean rebased;
  static String started = "not built";

  public static void main(String[] args) throws Exception {
    dir = Path.of(args[1]).toAbsolutePath();
    Files.createDirectories(dir);
    ctx.setMDCAdapter(new ch.qos.logback.classic.util.LogbackMDCAdapter());
    String failure = null;
    for (String line : Files.readAllLines(Path.of(args[0]))) {
      if (line.isBlank() || line.startsWith("#")) {
        continue;
      }
      String[] f = line.split(" ", 2);
      String rest = f.length > 1 ? f[1] : "";
      try {
        switch (f[0]) {
          case "set" -> set(rest.split(" ", 2));
          case "pre", "pregz" -> pre(rest.split(" "), f[0].equals("pregz"));
          case "mkdir" -> mkdir(rest.split(" "));
          case "build" -> {
            build();
            started = "built, no write";
          }
          case "write" -> {
            String[] w = rest.split(" ", 2);
            write(Instant.parse(w[0]), w[1]);
          }
          case "writen" -> {
            String[] w = rest.split(" ");
            Instant t = Instant.parse(w[0]);
            for (int i = 0; i < Integer.parseInt(w[1]); i++) {
              write(t.plusSeconds((long) i * Long.parseLong(w[2])), pad(w[4] + "-" + i, Integer.parseInt(w[3]) - 1));
            }
          }
          case "stop" -> appender.stop();
          default -> throw new IllegalArgumentException("unknown command " + f[0]);
        }
      } catch (Exception e) {
        failure = line + ": " + e;
        for (Throwable c = e.getCause(); c != null; c = c.getCause()) {
          failure += " / " + c;
        }
        break;
      }
    }
    tree();
    out.append("started: ").append(started).append('\n');
    if (failure != null) {
      out.append("exception: ").append(failure.replace(dir.toString(), "$DIR")).append('\n');
    }
    for (Status s : ctx.getStatusManager().getCopyOfStatusList()) {
      if (s.getLevel() >= Status.WARN) {
        String msg = s.getMessage().replace(dir.toString(), "$DIR").replaceAll("\\d{6,}\\.tmp", "<nanos>.tmp");
        out.append("status ").append(s.getLevel() == Status.WARN ? "WARN" : "ERROR").append(": ").append(msg);
        if (s.getThrowable() != null) {
          out.append(" (").append(s.getThrowable().toString().replace(dir.toString(), "$DIR")).append(')');
        }
        out.append('\n');
      }
    }
    System.out.print(out);
  }

  static String pad(String s, int n) {
    StringBuilder b = new StringBuilder(s);
    while (b.length() < n) {
      b.append('.');
    }
    return b.toString();
  }

  static String path(String rel) {
    return dir.resolve(rel).toString();
  }

  static void set(String[] kv) {
    switch (kv[0]) {
      case "currentLogFilename" -> factory.setCurrentLogFilename(path(kv[1]));
      case "archive" -> factory.setArchive(Boolean.parseBoolean(kv[1]));
      case "archivedLogFilenamePattern" -> factory.setArchivedLogFilenamePattern(path(kv[1]));
      case "archivedFileCount" -> factory.setArchivedFileCount(Integer.parseInt(kv[1]));
      case "maxFileSize" -> factory.setMaxFileSize(DataSize.parse(kv[1]));
      case "totalSizeCap" -> factory.setTotalSizeCap(DataSize.parse(kv[1]));
      default -> throw new IllegalArgumentException("unknown field " + kv[0]);
    }
  }

  static void pre(String[] a, boolean gz) throws Exception {
    Path p = dir.resolve(a[0]);
    Files.createDirectories(p.getParent());
    byte[] content = (pad("pre", Integer.parseInt(a[2]) - 1) + "\n").getBytes(StandardCharsets.UTF_8);
    if (gz) {
      ByteArrayOutputStream b = new ByteArrayOutputStream();
      try (GZIPOutputStream z = new GZIPOutputStream(b)) {
        z.write(content);
      }
      content = b.toByteArray();
    }
    Files.write(p, content);
    Files.setLastModifiedTime(p, FileTime.from(Instant.parse(a[1])));
  }

  static void mkdir(String[] a) throws Exception {
    Path p = dir.resolve(a[0]);
    Files.createDirectories(p);
    if (a.length > 1) {
      int mode = Integer.parseInt(a[1], 8);
      StringBuilder perms = new StringBuilder();
      for (int shift = 6; shift >= 0; shift -= 3) {
        int m = (mode >> shift) & 7;
        perms.append((m & 4) != 0 ? 'r' : '-').append((m & 2) != 0 ? 'w' : '-').append((m & 1) != 0 ? 'x' : '-');
      }
      Files.setPosixFilePermissions(p, PosixFilePermissions.fromString(perms.toString()));
    }
  }

  // build is AbstractOutputStreamAppenderFactory.build without the level filter and the async
  // wrapper: the appender (whose rolling policy buildAppender starts), its encoder, then start().
  @SuppressWarnings("unchecked")
  static void build() throws Exception {
    Method m = FileAppenderFactory.class.getDeclaredMethod("appender", LoggerContext.class);
    m.setAccessible(true);
    appender = (OutputStreamAppender<ILoggingEvent>) m.invoke(factory, ctx);
    PatternLayout layout = new PatternLayout();
    layout.setContext(ctx);
    layout.setPattern("%msg%n");
    layout.start();
    LayoutWrappingEncoder<ILoggingEvent> enc = new LayoutWrappingEncoder<>();
    enc.setContext(ctx);
    enc.setLayout(layout);
    enc.start();
    appender.setEncoder(enc);
    if (appender instanceof RollingFileAppender<ILoggingEvent> r && r.getTriggeringPolicy() instanceof SizeBasedTriggeringPolicy<?> s) {
      field(SizeBasedTriggeringPolicy.class, "invocationGate").set(s, new SimpleInvocationGate(Duration.buildByMilliseconds(0)));
    }
  }

  // timeBased returns the appender's time-based rolling policy, or null.
  @SuppressWarnings("unchecked")
  static TimeBasedRollingPolicy<ILoggingEvent> timeBased() {
    if (appender instanceof RollingFileAppender<ILoggingEvent> r && r.getRollingPolicy() instanceof TimeBasedRollingPolicy<?> p) {
      return (TimeBasedRollingPolicy<ILoggingEvent>) p;
    }
    return null;
  }

  static Field field(Class<?> c, String name) throws Exception {
    for (Class<?> k = c; k != null; k = k.getSuperclass()) {
      try {
        Field f = k.getDeclaredField(name);
        f.setAccessible(true);
        return f;
      } catch (NoSuchFieldException e) {
        // next class up
      }
    }
    throw new NoSuchFieldException(name);
  }

  static Method method(Class<?> c, String name, Class<?>... types) throws Exception {
    for (Class<?> k = c; k != null; k = k.getSuperclass()) {
      try {
        Method m = k.getDeclaredMethod(name, types);
        m.setAccessible(true);
        return m;
      } catch (NoSuchMethodException e) {
        // next class up
      }
    }
    throw new NoSuchMethodException(name);
  }

  // rebase does what the time-based policy's start() does, for time t, then starts the appender.
  static void rebase(long t) throws Exception {
    TimeBasedRollingPolicy<ILoggingEvent> p = timeBased();
    if (p != null && p.isStarted()) {
      TimeBasedFileNamingAndTriggeringPolicy<ILoggingEvent> tp = p.getTimeBasedFileNamingAndTriggeringPolicy();
      tp.setCurrentTime(t);
      long ts = t;
      String raw = ((RollingFileAppender<ILoggingEvent>) appender).rawFileProperty();
      if (raw != null && new File(raw).canRead()) {
        ts = new File(raw).lastModified();
      }
      method(tp.getClass(), "setDateInCurrentPeriod", long.class).invoke(tp, ts);
      long next = (long) method(tp.getClass(), "computeNextCheck", long.class).invoke(tp, ts);
      ((java.util.concurrent.atomic.AtomicLong) field(tp.getClass(), "atomicNextCheck").get(tp)).set(next);
      if (tp.getClass().getSimpleName().equals("SizeAndTimeBasedFileNamingAndTriggeringPolicy")) {
        field(tp.getClass(), "currentPeriodsCounter").set(tp, 0);
        FileNamePattern fnp = (FileNamePattern) field(TimeBasedRollingPolicy.class, "fileNamePattern").get(p);
        String regex = fnp.toRegexForFixedDate(Instant.ofEpochMilli(ts));
        String stem = regex.substring(regex.lastIndexOf('/') + 1);
        method(tp.getClass(), "computeCurrentPeriodsHighestCounterValue", String.class).invoke(tp, stem);
      }
      Field rf = field(TimeBasedRollingPolicy.class, "archiveRemover");
      ArchiveRemover orig = (ArchiveRemover) rf.get(p);
      if (orig != null) {
        Field cf = field(TimeBasedRollingPolicy.class, "compressionFuture");
        rf.set(p, Proxy.newProxyInstance(ArchiveRemover.class.getClassLoader(), new Class<?>[] {ArchiveRemover.class},
            (proxy, method, margs) -> {
              if (method.getName().equals("cleanAsynchronously")) {
                Future<?> c = (Future<?>) cf.get(p);
                if (c != null) {
                  c.get();
                }
                Future<?> clean = (Future<?>) method.invoke(orig, margs);
                clean.get();
                return clean;
              }
              return method.invoke(orig, margs);
            }));
      }
    }
    appender.start();
    started = String.valueOf(appender.isStarted());
  }

  static void write(Instant t, String msg) throws Exception {
    if (!rebased) {
      rebase(t.toEpochMilli());
      rebased = true;
    }
    TimeBasedRollingPolicy<ILoggingEvent> p = timeBased();
    if (p != null && p.isStarted()) {
      p.getTimeBasedFileNamingAndTriggeringPolicy().setCurrentTime(t.toEpochMilli());
    }
    LoggingEvent e = new LoggingEvent("Rolling", ctx.getLogger("r"), ch.qos.logback.classic.Level.INFO, msg, null, null);
    e.setTimeStamp(t.toEpochMilli());
    appender.doAppend(e);
    if (p != null) {
      Future<?> c = (Future<?>) field(TimeBasedRollingPolicy.class, "compressionFuture").get(p);
      if (c != null) {
        c.get();
      }
    }
  }

  static void tree() throws Exception {
    List<Path> paths = new ArrayList<>();
    try (Stream<Path> s = Files.walk(dir)) {
      s.filter(p -> !p.equals(dir)).sorted().forEach(paths::add);
    }
    for (Path p : paths) {
      String rel = dir.relativize(p).toString();
      if (Files.isDirectory(p)) {
        out.append("== ").append(rel).append("/\n");
        continue;
      }
      byte[] b = Files.readAllBytes(p);
      if (rel.endsWith(".gz")) {
        out.append("== ").append(rel).append(" (gz)\n");
        try (InputStream in = new GZIPInputStream(Files.newInputStream(p))) {
          out.append(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (Exception e) {
          out.append("<not gzip: ").append(e.getMessage()).append(">\n");
        }
      } else if (rel.endsWith(".zip")) {
        out.append("== ").append(rel).append(" (zip)\n");
        try (ZipInputStream in = new ZipInputStream(Files.newInputStream(p))) {
          for (ZipEntry e = in.getNextEntry(); e != null; e = in.getNextEntry()) {
            out.append("-- ").append(e.getName()).append('\n');
            out.append(new String(in.readAllBytes(), StandardCharsets.UTF_8));
          }
        }
      } else {
        out.append("== ").append(rel).append(" (").append(b.length).append(" bytes)\n");
        out.append(new String(b, StandardCharsets.UTF_8));
      }
    }
  }
}
