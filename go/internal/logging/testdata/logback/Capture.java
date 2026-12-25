// Capture formats events.txt with every pattern of patterns.txt as Dropwizard 5.0.2 does
// (AbstractAppenderFactory.buildLayout: a DropwizardLayout for the appender's TimeZone, the
// pattern with "%dwTimeZone" replaced by the zone's ID, then start), on the logback 1.5.34 of
// the master jar. Run by capture.sh.
//
// patterns.txt: name TAB appender-zone TAB pattern; '#' lines are comments.
// events.txt:   millis TAB level TAB logger TAB message [TAB exClass TAB exMessage
//               [TAB causeClass TAB causeMessage]]; in the message, \n, \t and \\ are escapes.
//               The logger ROOT is the root logger.
//
// Output, per pattern: "=== name", the layout's WARN and ERROR statuses, "start threw: ..." when
// start throws, "started: true|false", then one line per event: its index, a tab and the layout's
// output with \ as \\, newline as \n, CR as \r and tab as \t. The bytes are String.getBytes(UTF-8),
// as logback's encoder writes them (a lone surrogate is '?').
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.classic.util.LogbackMDCAdapter;
import ch.qos.logback.core.status.Status;
import io.dropwizard.logging.common.DropwizardLayout;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TimeZone;

public class Capture {
    public static void main(String[] args) throws Exception {
        List<String> patterns = Files.readAllLines(Path.of(args[0]), StandardCharsets.UTF_8);
        List<String> eventLines = Files.readAllLines(Path.of(args[1]), StandardCharsets.UTF_8);
        LoggerContext ctx = new LoggerContext();
        ctx.setMDCAdapter(new LogbackMDCAdapter());
        List<LoggingEvent> events = new ArrayList<>();
        for (String line : eventLines) {
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            events.add(event(ctx, line.split("\t", -1)));
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        write(out, "# system zone: " + TimeZone.getDefault().getID() + "\n");
        for (String line : patterns) {
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String[] f = line.split("\t", 3);
            TimeZone tz = TimeZone.getTimeZone(f[1]);
            ctx.getStatusManager().clear();
            write(out, "=== " + f[0] + "\n");
            DropwizardLayout layout = new DropwizardLayout(ctx, tz);
            layout.setPattern(f[2].replace("%dwTimeZone", tz.getID()));
            String threw = null;
            try {
                layout.start();
            } catch (Throwable t) {
                threw = t.toString();
            }
            for (Status s : ctx.getStatusManager().getCopyOfStatusList()) {
                if (s.getLevel() == Status.INFO) {
                    continue;
                }
                String msg = "status " + (s.getLevel() == Status.WARN ? "WARN" : "ERROR") + ": " + s.getMessage();
                if (s.getThrowable() != null) {
                    msg += " (" + s.getThrowable() + ")";
                }
                write(out, escape(msg) + "\n");
            }
            if (threw != null) {
                write(out, "start threw: " + escape(threw) + "\n");
            }
            write(out, "started: " + layout.isStarted() + "\n");
            if (!layout.isStarted()) {
                continue;
            }
            for (int i = 0; i < events.size(); i++) {
                String formatted;
                try {
                    formatted = escape(layout.doLayout(events.get(i)));
                } catch (Throwable t) {
                    formatted = "layout threw: " + escape(t.toString());
                }
                write(out, i + "\t" + formatted + "\n");
            }
        }
        Files.write(Path.of(args[2]), out.toByteArray());
    }

    static LoggingEvent event(LoggerContext ctx, String[] f) throws Exception {
        Logger logger = ctx.getLogger(f[2]);
        Throwable t = null;
        if (f.length > 4) {
            Throwable cause = null;
            if (f.length > 6) {
                cause = throwable(f[6], f[7], null);
            }
            t = throwable(f[4], f[5], cause);
        }
        LoggingEvent e = new LoggingEvent(Capture.class.getName(), logger, Level.toLevel(f[1]), unescape(f[3]), t, null);
        e.setTimeStamp(Long.parseLong(f[0]));
        e.setThreadName("main");
        return e;
    }

    static Throwable throwable(String cls, String msg, Throwable cause) throws Exception {
        Throwable t = (Throwable) Class.forName(cls).getConstructor(String.class).newInstance(msg);
        if (cause != null) {
            t.initCause(cause);
        }
        t.setStackTrace(new StackTraceElement[] {
            new StackTraceElement("io.cassandrareaper.service.RepairRunner", "run", "RepairRunner.java", 42),
        });
        return t;
    }

    static String unescape(String s) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' && i + 1 < s.length()) {
                char n = s.charAt(++i);
                b.append(n == 'n' ? '\n' : n == 't' ? '\t' : n);
            } else {
                b.append(c);
            }
        }
        return b.toString();
    }

    static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }

    static void write(ByteArrayOutputStream out, String s) {
        out.writeBytes(s.getBytes(StandardCharsets.UTF_8));
    }
}
