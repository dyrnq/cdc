package com.dyrnq.cdc.mysql;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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
 *     <li>a dedicated thread (a daemon thread: a capture that cannot be stopped must not keep
 *         the process alive, and its port bound, after the application has stopped);</li>
 *     <li>automatic reconnection on a broken connection (a binlog dump is a long connection and
 *         network hiccups are the norm). The stream goes on <b>where it stopped</b>, not where it
 *         started: a reconnect that went back to the starting position would read the whole
 *         stream again and publish everything twice;</li>
 *     <li>a watchdog that notices a source that does not send anything any more. The heartbeat of
 *         the source is the proof that the connection is alive (a quiet source sends its
 *         heartbeats at the same position again and again), and the capture asks the source over
 *         JDBC before it cuts the connection, so that it can tell a broken connection from a
 *         source that is gone;</li>
 *     <li>the event to {@link CdcRecord} conversion is delegated to {@link BinlogEventRouter}.</li>
 *     <li>a position that <b>cannot be read</b> is not consumed: an event that cannot be
 *     deserialized, a row that cannot be decoded and a schema that cannot be read cut the
 *     connection, and the transaction is read again from its beginning. The offset never moves
 *     past a row that was not published.</li>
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

        /**
         * The source refused the binlog file of the position: the file may have been purged.
         *
         * <p>The answer of the server is not always about a purge. The error 1236 of MySQL is
         * also what the server says when it closes an older connection because another replica
         * with the same server_id has connected - nothing is purged then, and a capture that
         * stops itself loses the stream for good. Only the source itself can tell the two
         * apart, so the capture is asked: it reads the binlog files of the source and says
         * whether the file of the position is really gone.
         *
         * <p>The default implementation does not confirm anything: the capture goes on and
         * reconnects, which is the safe answer when nobody can tell.
         *
         * @param cause the failure of the connection
         * @param file  the binlog file the capture asked for, {@code null} in the GTID mode
         * @return {@code true} when the file is really not on the source any more
         */
        default boolean confirmPurgedBinlog(Throwable cause, String file) {
            return false;
        }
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

    private volatile Thread watchdog;

    private volatile BinaryLogClient client;

    private volatile boolean connected;

    /**
     * The binlog file the client asked the source for.
     *
     * <p>It is the file the source refuses when it does not have it any more, so it is the file
     * the capture has to ask about when it wants to know whether the position is still on the
     * source.
     */
    private volatile String requestedFile;

    /**
     * The number of events the source has sent since the capture started.
     *
     * <p>It is the proof that the connection is alive: the heartbeat of the source counts too.
     * The position of the stream does not tell it: a quiet source sends its heartbeats at the
     * same position again and again, so a position that does not move does not mean that the
     * connection is broken.
     */
    private final AtomicLong eventsReceived = new AtomicLong();

    /**
     * The number of events the watchdog saw the last time it looked.
     */
    private volatile long lastSeenEvents;

    /**
     * The moment of the last event of the stream (milliseconds).
     */
    private volatile long lastEventAt;

    /**
     * The capture cut the connection itself, because the rows of a position cannot be decoded
     * (the schema of the source was not readable, or the rows cannot be decoded at all).
     */
    private volatile boolean cutByCapture;

    /**
     * The capture is blocked: the events of the connection are not published.
     *
     * <p>When a position cannot be read (an event that cannot be deserialized, rows that cannot be
     * decoded, a schema that cannot be read), the rows of that position must not be consumed: the
     * offset would move past them and they would never be read again. The capture cuts the
     * connection and reads the transaction again from its beginning, so nothing of the
     * connection may be published in the meantime - <b>not even the commit of the transaction
     * that cannot be read</b>: it would publish the transaction without the rows that are
     * missing, and the position would move past them.
     */
    private volatile boolean blocked;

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
        // A daemon thread: a capture that cannot be stopped must not keep the process alive (and
        // its port bound) after the application has stopped.
        t.setDaemon(true);
        this.thread = t;
        t.start();
        if (config.getSilenceTimeout() > 0) {
            if (config.getHeartbeatInterval() > 0) {
                Thread w = new Thread(this::watchLoop, "cdc-watchdog-" + config.getHost() + ":" + config.getPort());
                w.setDaemon(true);
                this.watchdog = w;
                w.start();
            } else {
                // without the heartbeat of the source, a quiet source and a broken connection look
                // the same: the capture would cut the connection of a database that nobody writes
                // to
                LOG.warning("the heartbeat of the source is off (heartbeat-interval=0): the capture cannot tell"
                        + " a quiet source from a broken connection, the watchdog is not started");
            }
        }
        LOG.info("binlog capture thread started: " + config.getHost() + ":" + config.getPort()
                + " serverId=" + config.getServerId()
                + " keepAlive=" + config.isKeepAlive()
                + " heartbeatIntervalMs=" + config.getHeartbeatInterval()
                + " silenceTimeoutMs=" + config.getSilenceTimeout());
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
        Thread w = this.watchdog;
        if (w != null) {
            this.watchdog = null;
            w.interrupt();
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
                if (isPurgedBinlog(e) && confirmPurged(e)) {
                    // The file of the position is not on the source any more: the position cannot
                    // be reached, and the same connection would fail the same way for ever. The
                    // capture stops here, and the log says why.
                    stopOnPurgedBinlog(e);
                    break;
                }
                if (cutByCapture) {
                    // The capture cut the connection itself (the position cannot be read): the
                    // line of the block says why, and it is written at most once every 30
                    // seconds. This one would only repeat it every few seconds.
                    LOG.log(Level.FINE, "binlog connection dropped at " + positionDesc() + ": " + e.getMessage(), e);
                } else {
                    LOG.log(
                            Level.WARNING,
                            "binlog connection dropped, reconnecting in 3 seconds at " + positionDesc() + ": "
                                    + e.getMessage(),
                            e);
                }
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
     * Watches the connection: it notices that the source does not send anything any more.
     *
     * <p>The heartbeat of the source is the proof that the connection is alive: it comes every
     * {@code heartbeat-interval} milliseconds, even when nobody writes to the database. A source
     * that stops sending its heartbeats has a broken connection, whatever the position of the
     * stream is (a quiet source sends its heartbeats at the same position again and again).
     *
     * <p>The connection is then cut <b>by the capture</b>, so that it reconnects at the position it
     * has reached and not at the position it started at. The capture asks the source over JDBC
     * before it cuts the connection: it tells whether the source itself is gone (the whole
     * database is down) or only the binlog connection is broken.
     */
    private void watchLoop() {
        long silenceTimeout = config.getSilenceTimeout();
        long step = Math.max(1000L, Math.min(silenceTimeout, config.getHeartbeatInterval()));
        while (running.get()) {
            sleepQuietly(step);
            if (!running.get() || !connected) {
                continue;
            }
            long events = eventsReceived.get();
            if (events != lastSeenEvents) {
                // the source has sent something: the connection is alive
                lastSeenEvents = events;
                lastEventAt = System.currentTimeMillis();
                continue;
            }
            if (System.currentTimeMillis() - lastEventAt < silenceTimeout) {
                continue;
            }
            // the source is silent for a long time: the heartbeat that should have come did not
            String why;
            if (schemaCache == null) {
                why = "the source cannot be asked (there is no schema cache)";
            } else if (schemaCache.ping()) {
                why = "the source answers over JDBC, only the binlog connection is broken";
            } else {
                why = "the source does not answer over JDBC either";
            }
            LOG.warning("the source does not send anything any more at " + positionDesc() + " (" + why
                    + "): the binlog connection is cut and the capture reconnects at its own position");
            cutConnection();
            // the next check is a new one
            lastEventAt = System.currentTimeMillis();
        }
    }

    /**
     * Asks the capture whether the binlog file of the position is really gone.
     *
     * <p>The refusal of the file is only a suspicion: the same error is what the source says
     * when it closes a connection because another replica with the same server_id has
     * connected. The capture reads the binlog files of the source and tells.
     *
     * @param cause the failure of the connection
     * @return {@code true} when the file of the position is not on the source any more
     */
    private boolean confirmPurged(Throwable cause) {
        if (stateListener == null) {
            // nobody can tell: the capture goes on, a reconnect is the safe answer
            return false;
        }
        try {
            return stateListener.confirmPurgedBinlog(cause, requestedFile);
        } catch (RuntimeException e) {
            LOG.log(
                    Level.WARNING,
                    "Failed to check whether the binlog file of the position is on the source any more: "
                            + e.getMessage(),
                    e);
            return false;
        }
    }

    /**
     * Whether the failure says that the binlog file of the position is not on the source any more.
     *
     * <p>The source purges its binlog files (the retention, a {@code PURGE BINARY LOGS}, a
     * {@code RESET MASTER}), and the file of the position is then not in the index of the files
     * any more. The server says so with the errors 1236 and 1237 of MySQL.
     *
     * <p>The error 1236 does not always mean that: the source says the same when it closes an
     * older connection because another replica with the same server_id has connected. Nothing is
     * purged then, and the capture that stops itself loses the stream for good.
     *
     * @param e the failure of the connection
     * @return {@code true} when the failure says that the file of the position has been purged
     */
    static boolean isPurgedBinlog(Throwable e) {
        Throwable cause = e;
        while (cause != null) {
            String message = cause.getMessage();
            if (message != null && isDuplicateReplica(message)) {
                // another replica with the same server_id has connected: the source closed this
                // connection, nothing has been purged
                return false;
            }
            if (cause instanceof ServerException server) {
                int code = server.getErrorCode();
                if (code == 1236 || code == 1237) {
                    return true;
                }
            }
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
     * Whether the answer of the source says that another replica with the same server_id has
     * connected.
     *
     * @param message the answer of the source
     * @return whether it is the answer about the replica that connected
     */
    static boolean isDuplicateReplica(String message) {
        return message != null
                && (message.contains("has connected to the source")
                        || message.contains("with the same server_uuid")
                        || message.contains("with the same server_id"));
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
        BinlogOffset resume = prepareTheReconnect();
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
            // the GTID mode asks for a set of transactions and not for a file
            this.requestedFile = null;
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
            // the file the source is asked for: it is the file the source refuses when it does
            // not have it any more
            this.requestedFile = file;
            LOG.info("starting in file/pos mode: " + file + ":" + position);
        }

        EventDeserializer deserializer = EventDeserializerFactory.create(tableMaps.raw(), config.getPartialJson());
        c.setEventDeserializer(deserializer);

        c.registerEventListener(this::onEvent);
        c.registerLifecycleListener(new BinaryLogClient.LifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                connectionEstablished();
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
                if (isPurgedBinlog(ex) && confirmPurged(ex)) {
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
                // The connector only warns and goes on to the next event: the rows of this event
                // would be lost, and the commit of the transaction that follows would move the
                // position past them. The capture does not let that happen.
                MySqlBinlogSource.this.onEventDeserializationFailure(ex);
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

    /**
     * Prepares the reconnect: the capture goes on where it stopped, not where it started.
     *
     * <p>Going back to the start of the configuration would read the whole stream again and
     * publish everything twice. The transaction that was being read is read again from its
     * beginning, so the records that are still buffered are dropped.
     *
     * @return the position the capture goes back to, {@code null} when nothing has been read yet
     */
    BinlogOffset prepareTheReconnect() {
        BinlogOffset resume = router.resumeOffset();
        if (resume != null) {
            // The connection broke in the middle of the stream: the capture goes on where it
            // stopped, not where it started. Going back to the start of the configuration would
            // read the whole stream again and publish everything twice.
            // The transaction that was being read is read again from its beginning, so the
            // records that are still buffered are dropped.
            router.resetTransaction();
        }
        return resume;
    }

    /**
     * The connection has been established: the capture is not blocked any more.
     *
     * <p>The transaction that could not be read is read again from its beginning (the resume
     * position is the beginning of the transaction), so the events of the new connection can be
     * published.
     */
    void connectionEstablished() {
        connected = true;
        blocked = false;
        // the clock of the silence starts here: the source has just answered, it has
        // had no reason to send anything yet
        lastEventAt = System.currentTimeMillis();
        lastSeenEvents = eventsReceived.get();
    }

    /**
     * @return whether the capture is blocked on a position that cannot be read
     */
    boolean blocked() {
        return blocked;
    }

    /**
     * @return the position the capture goes back to when the connection is cut
     */
    BinlogOffset resumeOffset() {
        return router.resumeOffset();
    }

    /**
     * Routes an event of the binlog and publishes the records it produces.
     *
     * <p>An event that cannot be read does not reach this method (the connector skips it and
     * reports it), but the events that follow it do: they are not published either, the
     * transaction they belong to is read again from its beginning.
     *
     * @param event the event
     */
    void onEvent(Event event) {
        // The event arrived: the connection is alive, whatever the event is (the heartbeat of the
        // source counts too - it is the only proof that a quiet source still has its connection)
        eventsReceived.incrementAndGet();
        if (blocked) {
            // The capture is blocked on a position that cannot be read: the events that follow it
            // are not published, the commit of the transaction in particular. It would publish the
            // transaction without the rows that could not be read, and the position would move
            // past them: they would be lost for good.
            return;
        }
        List<CdcRecord> records;
        try {
            records = router.route(event);
        } catch (SchemaUnavailableException e) {
            // The schema of a table cannot be read: the source does not answer. The rows of the
            // position cannot be decoded, so they must not be consumed - the connection is cut
            // here, and the capture reads them again when the source answers (dropping them
            // would lose the data, and the offset would move past them).
            blocked = true;
            logBlocked(
                    "the schema of the source cannot be read, the capture is blocked and the connection is cut: "
                            + e.getMessage(),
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
            blocked = true;
            logBlocked(
                    "the rows of " + e.table()
                            + " cannot be decoded, the capture is blocked and the connection is cut: " + e.reason(),
                    e);
            cutByCapture = true;
            cutConnection();
            return;
        } catch (CompressedTransactionException e) {
            // The transaction is compressed: the rows of it are inside the event of the binlog
            // and they cannot be decoded by the capture. They must not be consumed: the offset
            // would move past them and they would never be read again. The connection is cut,
            // and the capture reads the transaction again from its beginning - the rows are
            // published as soon as the source stops compressing its transactions.
            blocked = true;
            logBlocked(
                    "a compressed transaction cannot be read, the capture is blocked and the connection is cut: "
                            + e.getMessage(),
                    e);
            cutByCapture = true;
            cutConnection();
            return;
        } catch (TransactionTooLargeException e) {
            // The transaction does not fit in the memory of the capture: it must not be consumed
            // either (the offset would move past it and it would never be read again). The
            // connection is cut, and the capture reads the transaction again from its beginning -
            // it is published as soon as the limit is raised.
            blocked = true;
            logBlocked(
                    "a transaction is too big for the capture, the capture is blocked and the connection is cut: "
                            + e.getMessage(),
                    e);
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
     * Reports an event of the binlog that could not be read.
     *
     * <p>The connector does not abort when it cannot read an event: it says so and goes on to the
     * next one. The rows of the event would be lost, and the commit of the transaction that
     * follows would move the position past them. The capture does not let that happen: it is
     * blocked, the connection is cut, and the transaction is read again from its beginning (the
     * resume position is the beginning of the transaction), so the rows that could not be read
     * are read again instead of being lost.
     *
     * @param cause the failure of the connector
     */
    void onEventDeserializationFailure(Exception cause) {
        blocked = true;
        cutByCapture = true;
        logBlocked(
                "an event of the binlog cannot be read, the capture is blocked and the connection is cut: "
                        + cause.getMessage()
                        + " (the most common cause is a start position in the middle of a transaction: the TABLE_MAP"
                        + " of the table is missing then)",
                cause);
        cutConnection();
    }

    /**
     * Writes the line of a blocked capture.
     *
     * <p>The capture stays blocked as long as the source cannot be decoded, and it tries again
     * every few seconds: one line per attempt would drown the log, so the line is written at
     * most once every {@link #BLOCKED_LOG_INTERVAL_MS} milliseconds.
     *
     * @param message what cannot be read
     * @param cause   the failure
     */
    private void logBlocked(String message, Throwable cause) {
        long now = System.currentTimeMillis();
        long last = lastBlockedLogTs;
        if (last != 0L && now - last < BLOCKED_LOG_INTERVAL_MS) {
            return;
        }
        lastBlockedLogTs = now;
        LOG.log(Level.SEVERE, message, cause);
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
     * The binlog file the client asked the source for.
     *
     * @return the file, {@code null} in the GTID mode or before the first connection
     */
    public String requestedFile() {
        return requestedFile;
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
