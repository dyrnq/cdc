package com.dyrnq.cdc.mysql;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.network.ServerException;

/**
 * MySQL binlog capture source.
 *
 * <p>Wraps a {@link BinaryLogClient} into a component that can be started and stopped:
 * <ul>
 *     <li>a dedicated thread (<b>a non-daemon thread</b>, so that the data still in the stream is
 *         not cut off when the JVM exits);</li>
 *     <li>automatic reconnection on a broken connection (a binlog dump is a long connection and
 *         network hiccups are the norm). The stream goes on <b>where it stopped</b>, not where it
 *         started: a reconnect that went back to the starting position would read the whole
 *         stream again and publish everything twice;</li>
 *     <li>the event to {@link CdcRecord} conversion is delegated to {@link BinlogEventRouter}.</li>
 * </ul>
 *
 * <p><b>Single instance constraint</b>: a binlog dump is one ordered stream on the server and
 * cannot be sharded server side, so a MySQL instance can only have one capture replica
 * (otherwise the server_id conflicts / the data is consumed twice).
 */
public class MySqlBinlogSource implements Closeable {

    private static final Logger LOG = Logger.getLogger(MySqlBinlogSource.class.getName());

    /**
     * How often the line of a blocked capture is written (milliseconds).
     *
     * <p>The capture tries again every few seconds, and a position that cannot be decoded cannot
     * be decoded for as long as the source is not repaired: one line per attempt would drown the
     * log.
     */
    private static final long BLOCKED_LOG_INTERVAL_MS = 30_000L;

    /**
     * Change record callback.
     */
    public interface RecordListener {

        /**
         * Received a batch of change records (usually all the records of one transaction).
         *
         * @param records the change records
         */
        void onRecords(List<CdcRecord> records);
    }

    /**
     * Connection state callback.
     */
    public interface StateListener {

        /**
         * The connection has been established.
         */
        void onConnected();

        /**
         * The connection has been dropped.
         *
         * @param cause the reason of the disconnection
         */
        void onDisconnected(Throwable cause);

        /**
         * The capture cannot go on: the binlog file of the position is not on the source any
         * more.
         *
         * <p>The source stops the reading of the binlog and says why; a capture that listens
         * stops its pipeline and tells its operator that the window has to be loaded again. The
         * default implementation does nothing.
         *
         * @param cause the reason of the failure
         */
        default void onPurgedBinlog(Throwable cause) {}
    }

    private final MySqlSourceConfig config;

    private final TableMapRegistry tableMaps = new TableMapRegistry();

    private final TableSchemaCache schemaCache;

    private final BinlogEventRouter router;

    private final RecordListener recordListener;

    private final StateListener stateListener;

    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * Whether the failure of a purged binlog has already been reported: the source stops on the
     * first one, and the shutdown of the connection produces a second one.
     */
    private final AtomicBoolean purgedReported = new AtomicBoolean(false);

    private volatile Thread thread;

    private volatile BinaryLogClient client;

    private volatile boolean connected;

    /**
     * The capture cut the connection itself, because the rows of a position cannot be decoded
     * (the schema of the source was not readable, or the rows cannot be decoded at all).
     */
    private volatile boolean cutByCapture;

    /**
     * The moment of the last line of a blocked capture.
     */
    private volatile long lastBlockedLogTs;

    public MySqlBinlogSource(
            MySqlSourceConfig config,
            TableSchemaCache schemaCache,
            RecordListener recordListener,
            StateListener stateListener) {
        this.config = config;
        this.schemaCache = schemaCache;
        this.router = new BinlogEventRouter(config, tableMaps, schemaCache);
        this.recordListener = recordListener;
        this.stateListener = stateListener;
    }

    /**
     * Starts the capture thread.
     */
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread t = new Thread(this::runLoop, "cdc-binlog-" + config.getHost() + ":" + config.getPort());
        t.setDaemon(false);
        this.thread = t;
        t.start();
        LOG.info("binlog capture thread started: " + config.getHost() + ":" + config.getPort()
                + " serverId=" + config.getServerId()
                + " keepAlive=" + config.isKeepAlive()
                + " heartbeatIntervalMs=" + config.getHeartbeatInterval());
    }

    /**
     * Stops the capture thread (graceful shutdown: disconnect the connection, then wait for
     * the thread to exit).
     */
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        BinaryLogClient c = this.client;
        if (c != null) {
            try {
                c.disconnect();
            } catch (IOException e) {
                LOG.log(Level.FINE, "exception while disconnecting the binlog connection", e);
            }
        }
        Thread t = this.thread;
        if (t != null) {
            try {
                t.join(10_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        this.thread = null;
        LOG.info("binlog capture thread stopped");
    }

    @Override
    public void close() {
        stop();
        if (schemaCache != null) {
            schemaCache.close();
        }
    }

    private void runLoop() {
        while (running.get()) {
            try {
                connectAndListen();
            } catch (IOException e) {
                if (!running.get()) {
                    break;
                }
                if (isPurgedBinlog(e)) {
                    // The file of the position is not on the source any more: the position cannot
                    // be reached, and the same connection would fail the same way for ever. The
                    // capture stops here, and the log says why.
                    stopOnPurgedBinlog(e);
                    break;
                }
                LOG.log(
                        Level.WARNING,
                        "binlog connection dropped, reconnecting in 3 seconds at " + positionDesc() + ": "
                                + e.getMessage(),
                        e);
                if (stateListener != null) {
                    stateListener.onDisconnected(e);
                }
                // The capture cut the connection itself (the rows of a position cannot be
                // decoded): the wait of the reconnect is the one that is needed.
                cutByCapture = false;
                sleepQuietly(3000L);
            }
            if (cutByCapture) {
                // The capture cut the connection itself: the rows of the position cannot be
                // decoded. It waits a moment before it connects again, so that a source that
                // stays broken does not turn into a busy loop.
                cutByCapture = false;
                sleepQuietly(3000L);
            }
        }
    }

    /**
     * Whether the failure says that the binlog file of the position is not on the source any more.
     *
     * <p>The source purges its binlog files (the retention, a {@code PURGE BINARY LOGS}, a
     * {@code RESET MASTER}), and the file of the position is then not in the index of the files
     * any more. The server says so with the errors 1236 and 1237 of MySQL.
     *
     * @param e the failure of the connection
     * @return {@code true} when the file of the position has been purged
     */
    static boolean isPurgedBinlog(Throwable e) {
        Throwable cause = e;
        while (cause != null) {
            if (cause instanceof ServerException server) {
                int code = server.getErrorCode();
                if (code == 1236 || code == 1237) {
                    return true;
                }
            }
            String message = cause.getMessage();
            if (message != null
                    && (message.contains("Could not find first log file name in binary log index file")
                            || message.contains("Could not find the last log file name in binary log index file"))) {
                return true;
            }
            cause = cause.getCause() == cause ? null : cause.getCause();
        }
        return false;
    }

    /**
     * Stops the capture: the binlog file of the position is not on the source any more.
     *
     * <p>The position cannot be reached, and every reconnect would fail the same way: the capture
     * stops instead of asking the source again and again. The failure is reported once (the
     * shutdown of the connection produces it a second time), and the capture that listens stops
     * its pipeline.
     *
     * @param cause the failure of the connection
     */
    private void stopOnPurgedBinlog(Throwable cause) {
        if (!purgedReported.compareAndSet(false, true)) {
            return;
        }
        LOG.log(
                Level.SEVERE,
                "the binlog file of the position is not on the source any more ("
                        + (cause == null ? "unknown" : cause.getMessage()) + "): the capture stops at "
                        + positionDesc() + ". The increments that were written after that position are not in the"
                        + " binlog of the source any more, and they cannot be read. Load the rows of the window again"
                        + " (a snapshot of the source), or set cdc.capture.purged-binlog-policy to 'earliest' or"
                        + " 'latest' and start the capture again",
                cause);
        running.set(false);
        if (stateListener != null) {
            stateListener.onPurgedBinlog(cause);
        }
    }

    private void connectAndListen() throws IOException {
        BinaryLogClient c =
                new BinaryLogClient(config.getHost(), config.getPort(), config.getUsername(), config.getPassword());
        c.setServerId(config.getServerId());
        c.setKeepAlive(config.isKeepAlive());
        c.setHeartbeatInterval(config.getHeartbeatInterval());
        c.setConnectTimeout(config.getConnectTimeout());

        // The GTID mode and the file/pos mode are mutually exclusive:
        // calling setGtidSet is exactly what turns the GTID mode on
        String gtidSet = config.getGtidSet();
        BinlogOffset resume = router.resumeOffset();
        if (resume != null) {
            // The connection broke in the middle of the stream: the capture goes on where it
            // stopped, not where it started. Going back to the start of the configuration would
            // read the whole stream again and publish everything twice.
            // The transaction that was being read is read again from its beginning, so the
            // records that are still buffered are dropped.
            router.resetTransaction();
        }
        if (gtidSet != null && !gtidSet.isBlank()) {
            // In the GTID mode the position is the set of the executed GTIDs: the server sends
            // the transactions that are not in it. The set of the configuration is merged with
            // the transactions committed during this session, so that a reconnect does not send
            // the whole configured set again.
            String set = gtidSet;
            if (resume != null) {
                String executed = resume.getGtid();
                if (executed != null && !executed.isBlank()) {
                    GtidSet combined = new GtidSet();
                    combined.add(gtidSet);
                    combined.add(executed);
                    set = combined.toSetString();
                }
            }
            c.setGtidSet(set);
            LOG.info("starting in GTID mode: " + set);
        } else {
            String file = config.getBinlogFilename();
            long position = config.getBinlogPosition();
            if (resume != null && resume.isValid()) {
                file = resume.getFile();
                position = resume.getPosition();
            }
            c.setBinlogFilename(file);
            c.setBinlogPosition(position);
            LOG.info("starting in file/pos mode: " + file + ":" + position);
        }

        EventDeserializer deserializer = EventDeserializerFactory.create(tableMaps.raw());
        c.setEventDeserializer(deserializer);

        c.registerEventListener(this::onEvent);
        c.registerLifecycleListener(new BinaryLogClient.LifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                connected = true;
                LOG.info("binlog connection established: " + config.getHost() + ":" + config.getPort()
                        + " serverId=" + config.getServerId()
                        + " position=" + positionDesc());
                if (stateListener != null) {
                    stateListener.onConnected();
                }
            }

            @Override
            public void onCommunicationFailure(BinaryLogClient client, Exception ex) {
                connected = false;
                if (isPurgedBinlog(ex)) {
                    // The file of the position is not on the source any more. The connector
                    // swallows this failure and returns: the capture would connect again, and
                    // the source would refuse the same file again, for ever. The capture stops
                    // here, and the log says why.
                    stopOnPurgedBinlog(ex);
                    return;
                }
                LOG.log(Level.WARNING, "binlog communication failed at " + positionDesc() + ": " + ex.getMessage(), ex);
            }

            @Override
            public void onEventDeserializationFailure(BinaryLogClient client, Exception ex) {
                // The most common case is that, when joining in the middle with file/pos, the
                // first event is already a row event (the TABLE_MAP is missing); the connector
                // only warns and does not abort - without logging it the rows are silently lost
                LOG.log(Level.WARNING, "event deserialization failed (rows may be lost): " + ex.getMessage(), ex);
            }

            @Override
            public void onDisconnect(BinaryLogClient client) {
                connected = false;
                LOG.info("binlog connection closed at " + positionDesc());
            }
        });

        this.client = c;
        try {
            c.connect();
        } finally {
            this.client = null;
            connected = false;
        }
    }

    private void onEvent(Event event) {
        List<CdcRecord> records;
        try {
            records = router.route(event);
        } catch (SchemaUnavailableException e) {
            // The schema of a table cannot be read: the source does not answer. The rows of the
            // position cannot be decoded, so they must not be consumed - the connection is cut
            // here, and the capture reads them again when the source answers (dropping them
            // would lose the data, and the offset would move past them).
            LOG.log(
                    Level.WARNING,
                    "the schema of the source cannot be read, the connection is cut: " + e.getMessage(),
                    e);
            cutByCapture = true;
            cutConnection();
            return;
        } catch (UndecodableRowException e) {
            // The rows of this position cannot be decoded (the TABLE_MAP of their table is
            // missing, or their schema does not match the binlog). They must not be consumed:
            // the offset would move past them and they would never be read again. The connection
            // is cut, and the capture reads the transaction again from its beginning - the rows
            // are published as soon as they can be decoded.
            logBlocked(e);
            cutByCapture = true;
            cutConnection();
            return;
        }
        if (!records.isEmpty() && recordListener != null) {
            recordListener.onRecords(records);
        }
        // the capture is not blocked any more: the next block is written in the log again
        lastBlockedLogTs = 0L;
    }

    /**
     * Writes the line of a blocked capture.
     *
     * <p>The capture stays blocked as long as the source cannot be decoded, and it tries again
     * every few seconds: one line per attempt would drown the log, so the line is written at
     * most once every {@link #BLOCKED_LOG_INTERVAL_MS} milliseconds.
     *
     * @param e the failure of the decoding
     */
    private void logBlocked(UndecodableRowException e) {
        long now = System.currentTimeMillis();
        long last = lastBlockedLogTs;
        if (last != 0L && now - last < BLOCKED_LOG_INTERVAL_MS) {
            return;
        }
        lastBlockedLogTs = now;
        LOG.log(
                Level.SEVERE,
                "the rows of " + e.table() + " cannot be decoded, the capture is blocked and the connection is cut: "
                        + e.reason(),
                e);
    }

    /**
     * Cuts the connection of the binlog: the capture connects again and goes on where it stopped.
     */
    private void cutConnection() {
        BinaryLogClient c = this.client;
        if (c == null) {
            return;
        }
        try {
            c.disconnect();
        } catch (IOException e) {
            LOG.log(Level.FINE, "exception while cutting the binlog connection", e);
        }
    }

    /**
     * The last known position of the stream, for the log.
     *
     * <p>It is the position of the last event that was read: when the connection breaks, it
     * tells the operator how far the capture got before it was lost.
     *
     * @return the position, or {@code unknown} when nothing was read yet
     */
    private String positionDesc() {
        String file = router.binlogFile();
        if (file == null || file.isBlank()) {
            return "unknown";
        }
        return file + ":" + router.lastPosition();
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * @return whether the connection is established
     */
    public boolean isConnected() {
        return connected;
    }

    /**
     * @return whether it is running
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * @return the TABLE_MAP registry
     */
    public TableMapRegistry tableMaps() {
        return tableMaps;
    }

    /**
     * @return the table schema cache
     */
    public TableSchemaCache schemaCache() {
        return schemaCache;
    }

    /**
     * @return the event router (used to read the position, the counters and the other runtime state)
     */
    public BinlogEventRouter router() {
        return router;
    }

    /**
     * Triggers a full invalidation of the schema cache (used by the management API).
     */
    public void invalidateSchema() {
        if (schemaCache != null) {
            schemaCache.invalidateAll();
        }
    }
}
