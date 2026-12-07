package com.dyrnq.cdc.capture;

import java.nio.file.Paths;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.noear.solon.Solon;
import org.noear.solon.SolonApp;
import org.noear.solon.SolonProps;
import org.noear.solon.core.util.MultiMap;
import com.dyrnq.cdc.spi.log.CdcLog;

/**
 * Entry point of the capture side.
 *
 * <p><b>Single instance constraint</b>: a binlog dump is one ordered stream on the server and
 * cannot be sharded server-side, so only one capture replica may run against the same MySQL
 * instance (otherwise the server_id collides or the same data is consumed twice).
 *
 * <p>Configuration sources (from lowest to highest priority):
 * <ol>
 *     <li>{@code app.yml} on the classpath;</li>
 *     <li>an external configuration file (the path given by the system property {@code cdc.config}
 *     or the environment variable {@code CDC_CONFIG});</li>
 *     <li>command line arguments, e.g. {@code --cdc.capture.mysql.host=127.0.0.1}.</li>
 * </ol>
 */
public class CaptureApp {

    private static final Logger LOG = Logger.getLogger(CaptureApp.class.getName());

    /**
     * Starts the capture side.
     *
     * @param args command line arguments
     * @throws Exception if startup fails
     */
    public static void main(String[] args) throws Exception {
        // The log of the process is UTF-8, whatever the locale of the host is: the bytes of the
        // log are the bytes of the text of the rows.
        CdcLog.ensureUtf8();
        SolonApp app = Solon.start(CaptureApp.class, args, a -> loadExternalConfig(a));
        // The server of the application is up: the capture reads the source only now. A capture
        // that could not bind its port must not publish anything (see CaptureService).
        if (app.context().isStarted()) {
            // The framework may have replaced the handlers of the log: they are set back to UTF-8
            CdcLog.ensureUtf8();
            CaptureService capture = app.context().getBean(CaptureService.class);
            if (capture != null) {
                try {
                    capture.startCapture();
                } catch (RuntimeException e) {
                    // The capture does not start (the offset storage is broken, the start position
                    // is not on the source any more): the process goes away instead of staying up
                    // with its port bound and nothing captured. An orchestrator that sees a
                    // healthy process would not know that the capture is dead.
                    LOG.log(Level.SEVERE, "The capture does not start: " + e.getMessage(), e);
                    Solon.stop(1);
                    return;
                }
            }
        }
        // Block until the process receives a stop signal (Solon registers a JVM shutdown hook and
        // performs a graceful shutdown)
        app.block();
    }

    /**
     * Loads the external configuration of the application: the file that the operator edits (the
     * {@code conf/app.yml} of the distribution), whose path is given by the system property
     * {@code cdc.config} or by the environment variable {@code CDC_CONFIG}.
     *
     * <p>The file is loaded on top of the configuration of the jar, so that the operator can
     * change it without touching the jar. The arguments of the command line have the priority
     * over the file: the load overwrites them, so they are put back afterwards.
     *
     * @param app the application
     */
    static void loadExternalConfig(SolonApp app) {
        String external = System.getProperty("cdc.config");
        if (external == null || external.isBlank()) {
            external = System.getenv("CDC_CONFIG");
        }
        if (external == null || external.isBlank()) {
            return;
        }
        try {
            SolonProps cfg = app.cfg();
            cfg.loadAdd(Paths.get(external).toAbsolutePath().toUri().toURL());
            // The arguments of the command line have the priority over the file (see the
            // javadoc of the class): the load above has overwritten them, so they are put back.
            MultiMap<String> args = cfg.argx();
            for (String key : args.keySet()) {
                cfg.put(key, args.get(key));
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load external configuration: " + external, e);
        }
    }
}
