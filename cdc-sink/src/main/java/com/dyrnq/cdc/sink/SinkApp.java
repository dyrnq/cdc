package com.dyrnq.cdc.sink;

import java.nio.file.Paths;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.noear.solon.Solon;
import org.noear.solon.SolonApp;
import org.noear.solon.SolonProps;
import org.noear.solon.core.util.MultiMap;
import com.dyrnq.cdc.spi.log.CdcLog;

/**
 * Entry point of the sink side.
 *
 * <p><b>Horizontally scalable</b>: any number of replicas can run in the same consumer group, sharing the topic partitions.
 * Unlike capture, the sink has no single-instance constraint.
 *
 * <p>Configuration sources (priority from lowest to highest):
 * <ol>
 *     <li>{@code app.yml} on the classpath;</li>
 *     <li>an external configuration file (the path given by the system property {@code cdc.config} or the environment variable {@code CDC_CONFIG});</li>
 *     <li>command-line arguments, e.g. {@code --cdc.sink.mq.options.bootstrap-servers=10.0.0.9:9092}.</li>
 * </ol>
 */
public class SinkApp {

    private static final Logger LOG = Logger.getLogger(SinkApp.class.getName());

    /**
     * Starts the sink.
     *
     * @param args command-line arguments
     * @throws Exception if startup fails
     */
    public static void main(String[] args) throws Exception {
        // The log of the process is UTF-8, whatever the locale of the host is: the bytes of the
        // log are the bytes of the text of the rows.
        CdcLog.ensureUtf8();
        SolonApp app = Solon.start(SinkApp.class, args, a -> loadExternalConfig(a));
        // The server of the application is up: the sink takes the messages of the queue only now. A
        // sink that could not bind its port must not consume anything (see SinkService).
        if (app.context().isStarted()) {
            // The framework may have replaced the handlers of the log: they are set back to UTF-8
            CdcLog.ensureUtf8();
            SinkService sink = app.context().getBean(SinkService.class);
            if (sink != null) {
                try {
                    sink.startConsuming();
                } catch (RuntimeException e) {
                    // The sink does not start (the configuration of the landing is wrong): the
                    // process goes away instead of staying up with its port bound and nothing
                    // consumed. An orchestrator that sees a healthy process would not know that
                    // the sink is dead.
                    LOG.log(Level.SEVERE, "The sink does not start: " + e.getMessage(), e);
                    Solon.stop(1);
                    return;
                }
            }
        }
        // Block until the process receives a stop signal (Solon registers a JVM shutdown hook, so it shuts down
        // gracefully)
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
            throw new IllegalStateException("Failed to load external config: " + external, e);
        }
    }
}
