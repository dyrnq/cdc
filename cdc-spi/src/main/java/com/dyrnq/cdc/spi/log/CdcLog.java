package com.dyrnq.cdc.spi.log;

import java.util.logging.ConsoleHandler;
import java.util.logging.Level;
import java.util.logging.LogManager;
import java.util.logging.Logger;

/**
 * A small helper for the log of the shutdown.
 *
 * <p><b>Why</b>: the JDK closes the handlers of {@code java.util.logging} when the JVM shuts down.
 * The {@code LogManager} registers a shutdown hook ("Logging-Cleaner") that resets the
 * configuration, and that hook runs <b>in parallel</b> with the hook of the framework. The result is
 * that the handlers of the root logger are usually gone before the application writes its last
 * lines: the messages of the shutdown are then counted, formatted and dropped, without any error.
 *
 * <p>{@link #ensureConsoleHandler()} puts a console handler back when it is missing, so that the
 * last lines of the process (the counters of the shutdown) really reach the operator.
 *
 * <p>The handler writes to {@code System.err}, exactly like the default one of the JDK, and it uses
 * the same formatter: the lines look the same as the other ones of the log.
 */
public final class CdcLog {

    private CdcLog() {
        // a utility class
    }

    /**
     * Makes sure that the log works.
     *
     * <p>It does nothing when the root logger still has a handler (the normal case). It never
     * throws: a broken log must not break the shutdown.
     */
    public static void ensureConsoleHandler() {
        try {
            Logger root = LogManager.getLogManager().getLogger("");
            if (root.getHandlers().length > 0) {
                return;
            }
            ConsoleHandler handler = new ConsoleHandler();
            // the level of the logger decides what is written, the handler passes everything on
            handler.setLevel(Level.ALL);
            root.addHandler(handler);
        } catch (Exception | LinkageError e) {
            // the log is not worth breaking the shutdown for
        }
    }
}
