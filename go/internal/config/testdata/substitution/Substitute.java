// Captures what Reaper's Java build hands to Jackson after ${VAR} substitution.
//
// Run with: java -cp <cassandra-reaper jar> Substitute.java <case.in>
//
// It builds a Bootstrap for ReaperApplication, calls initialize (which wraps the file source in a
// non-strict EnvironmentVariableSubstitutor, then a strict one), opens the file through
// bootstrap.getConfigurationSourceProvider() and writes to stdout either
//   OK\n followed by the bytes read, or
//   ERROR\n<exception class simple name>\n<getMessage()> (no trailing newline).

import io.cassandrareaper.ReaperApplication;
import io.cassandrareaper.ReaperApplicationConfiguration;
import io.dropwizard.core.setup.Bootstrap;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

public class Substitute {
  public static void main(String[] args) throws Exception {
    OutputStream out = System.out;
    byte[] body;
    try {
      ReaperApplication app = new ReaperApplication();
      Bootstrap<ReaperApplicationConfiguration> bootstrap = new Bootstrap<>(app);
      app.initialize(bootstrap);
      try (InputStream in = bootstrap.getConfigurationSourceProvider().open(args[0])) {
        body = in.readAllBytes();
      }
    } catch (Exception e) {
      String err = "ERROR\n" + e.getClass().getSimpleName() + "\n" + e.getMessage();
      out.write(err.getBytes(StandardCharsets.UTF_8));
      out.flush();
      return;
    }
    out.write("OK\n".getBytes(StandardCharsets.UTF_8));
    out.write(body);
    out.flush();
  }
}
