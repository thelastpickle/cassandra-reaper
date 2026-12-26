// Captures how Reaper's Java build (Dropwizard 5.0.2, Jackson) loads a configuration file.
//
// Run with: java -cp <cassandra-reaper jar> Capture.java <file.yml>...
//
// For each <case>.yml it writes <case>.out:
//   OK, then one line <path>=<value> per path of the first-line comment "# probe: <path>, ...";
//   or ERROR, then the exception message exactly as getMessage() gives it.
//
// A probe path is read with getters: segments are separated by dots, "name[i]" indexes a list (null past its end),
// a map takes the longest remaining dotted key it holds, Optional is unwrapped. "logging" and
// "server" read getLoggingFactory() and getServerFactory(). A segment ending in "()" calls the
// method of that exact name ("isEnableCrossOrigin()", "getMetricsFactory()"). A path ending in
// "@level" prints the logback level DefaultLoggingFactory.toLevel gives for the text; a path ending
// in "@class" prints the simple class name of the value (CFG-07: which connector type was bound). A
// path ending in "@configure" calls configure() on the LoggingFactory it reads, as Dropwizard does
// at startup (ConfiguredCommand.run), and prints "ok" or "failed: " with the exception's messages,
// causes included (CFG-11: logger objects are bound only then). A probe "logback:<name>@<attr>",
// read after a "@configure", reads logback's logger <name> (getLogger: "ROOT" in any case is the
// root): its own level, effective level, additivity, or the number of appenders attached to it
// (attr level, effective, additive, appenders; Dropwizard's InstrumentedAppender is not counted).

import io.cassandrareaper.ReaperApplication;
import io.cassandrareaper.ReaperApplicationConfiguration;
import io.dropwizard.core.setup.Bootstrap;
import com.codahale.metrics.MetricRegistry;
import io.dropwizard.logging.common.DefaultLoggingFactory;
import io.dropwizard.logging.common.LoggingFactory;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.core.Appender;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class Capture {
  public static void main(String[] args) throws Exception {
    for (String file : args) {
      Path in = Path.of(file);
      String name = in.getFileName().toString().replaceFirst("\\.yml$", ".out");
      Files.writeString(in.resolveSibling(name), capture(file), StandardCharsets.UTF_8);
    }
  }

  static String capture(String file) throws Exception {
    List<String> probes = probes(Path.of(file));
    Object config;
    try {
      ReaperApplication app = new ReaperApplication();
      Bootstrap<ReaperApplicationConfiguration> bootstrap = new Bootstrap<>(app);
      app.initialize(bootstrap);
      config =
          bootstrap
              .getConfigurationFactoryFactory()
              .create(
                  ReaperApplicationConfiguration.class,
                  bootstrap.getValidatorFactory().getValidator(),
                  bootstrap.getObjectMapper(),
                  "dw")
              .build(bootstrap.getConfigurationSourceProvider(), file);
    } catch (Exception e) {
      return "ERROR\n" + e.getMessage() + "\n";
    }
    StringBuilder out = new StringBuilder("OK\n");
    for (String probe : probes) {
      out.append(probe).append('=').append(String.valueOf(read(config, probe))).append('\n');
    }
    return out.toString();
  }

  static List<String> probes(Path file) throws Exception {
    List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
    List<String> out = new ArrayList<>();
    if (!lines.isEmpty() && lines.get(0).startsWith("# probe:")) {
      for (String p : lines.get(0).substring("# probe:".length()).split(",")) {
        if (!p.isBlank()) {
          out.add(p.trim());
        }
      }
    }
    return out;
  }

  static Object read(Object root, String probe) throws Exception {
    if (probe.startsWith("logback:")) {
      return logback(probe.substring("logback:".length()));
    }
    boolean level = probe.endsWith("@level");
    boolean klass = probe.endsWith("@class");
    boolean configure = probe.endsWith("@configure");
    String path = level ? probe.substring(0, probe.length() - "@level".length())
        : klass ? probe.substring(0, probe.length() - "@class".length())
        : configure ? probe.substring(0, probe.length() - "@configure".length()) : probe;
    String[] parts = path.split("\\.");
    Object cur = root;
    for (int i = 0; i < parts.length && cur != null; i++) {
      if (cur instanceof Map<?, ?> map) {
        int j = parts.length;
        while (j > i && !map.containsKey(String.join(".", List.of(parts).subList(i, j)))) {
          j--;
        }
        if (j == i) {
          return null;
        }
        cur = unwrap(map.get(String.join(".", List.of(parts).subList(i, j))));
        i = j - 1;
        continue;
      }
      String part = parts[i];
      Integer index = null;
      if (part.matches(".+\\[\\d+\\]")) {
        index = Integer.valueOf(part.substring(part.indexOf('[') + 1, part.length() - 1));
        part = part.substring(0, part.indexOf('['));
      }
      cur = unwrap(property(cur, part));
      if (index != null && cur != null) {
        List<?> list = (List<?>) cur;
        cur = index < list.size() ? unwrap(list.get(index)) : null;
      }
    }
    if (klass) {
      return cur == null ? null : cur.getClass().getSimpleName();
    }
    if (configure) {
      try {
        ((LoggingFactory) cur).configure(new MetricRegistry(), "cassandra-reaper");
        return "ok";
      } catch (Exception e) {
        StringBuilder msg = new StringBuilder("failed: " + e.getMessage());
        for (Throwable c = e.getCause(); c != null; c = c.getCause()) {
          msg.append(" / ").append(c.getMessage());
        }
        return msg.toString().replace('\n', ' ');
      }
    }
    if (level) {
      Method m = DefaultLoggingFactory.class.getDeclaredMethod("toLevel", String.class);
      m.setAccessible(true);
      return m.invoke(null, cur == null ? null : String.valueOf(cur));
    }
    return cur;
  }

  static Object logback(String spec) {
    int at = spec.lastIndexOf('@');
    String attr = spec.substring(at + 1);
    LoggerContext ctx = (LoggerContext) LoggerFactory.getILoggerFactory();
    ch.qos.logback.classic.Logger l = ctx.getLogger(spec.substring(0, at));
    switch (attr) {
      case "level":
        return l.getLevel();
      case "effective":
        return l.getEffectiveLevel();
      case "additive":
        return l.isAdditive();
      case "appenders":
        int n = 0;
        for (var it = l.iteratorForAppenders(); it.hasNext(); ) {
          Appender<?> a = it.next();
          if (!a.getClass().getSimpleName().equals("InstrumentedAppender")) {
            n++;
          }
        }
        return n;
      default:
        throw new IllegalArgumentException("no logback attribute " + attr);
    }
  }

  static Object unwrap(Object o) {
    return o instanceof Optional<?> opt ? opt.orElse(null) : o;
  }

  static Object property(Object obj, String name) throws Exception {
    if (name.endsWith("()")) {
      return method(obj, name.substring(0, name.length() - 2));
    }
    String cap = Character.toUpperCase(name.charAt(0)) + name.substring(1);
    List<String> getters = new ArrayList<>(List.of("get" + cap, "is" + cap, name));
    if (name.equals("logging")) {
      getters.add(0, "getLoggingFactory");
    } else if (name.equals("server")) {
      getters.add(0, "getServerFactory");
    }
    for (String g : getters) {
      for (Class<?> c = obj.getClass(); c != null; c = c.getSuperclass()) {
        try {
          Method m = c.getDeclaredMethod(g);
          m.setAccessible(true);
          return m.invoke(obj);
        } catch (NoSuchMethodException e) {
          // next class up
        }
      }
    }
    for (Class<?> c = obj.getClass(); c != null; c = c.getSuperclass()) {
      try {
        Field f = c.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(obj);
      } catch (NoSuchFieldException e) {
        // next class up
      }
    }
    throw new IllegalArgumentException("no property " + name + " on " + obj.getClass());
  }

  static Object method(Object obj, String name) throws Exception {
    for (Class<?> c = obj.getClass(); c != null; c = c.getSuperclass()) {
      try {
        Method m = c.getDeclaredMethod(name);
        m.setAccessible(true);
        return m.invoke(obj);
      } catch (NoSuchMethodException e) {
        // next class up
      }
    }
    throw new IllegalArgumentException("no method " + name + " on " + obj.getClass());
  }
}
