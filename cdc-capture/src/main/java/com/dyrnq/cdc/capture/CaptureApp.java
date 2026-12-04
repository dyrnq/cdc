package com.dyrnq.cdc.capture;

import java.nio.file.Paths;
import org.noear.solon.Solon;
import org.noear.solon.SolonApp;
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
                capture.startCapture();
            }
        }
        // Block until the process receives a stop signal (Solon registers a JVM shutdown hook and
        // performs a graceful shutdown)
        app.block();
    }

    private static void loadExternalConfig(SolonApp app) {
        String external = System.getProperty("cdc.config");
        if (external == null || external.isBlank()) {
            external = System.getenv("CDC_CONFIG");
        }
        if (external == null || external.isBlank()) {
            return;
        }
        try {
            app.cfg().loadAdd(Paths.get(external).toAbsolutePath().toUri().toURL());
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load external configuration: " + external, e);
        }
    }
}
