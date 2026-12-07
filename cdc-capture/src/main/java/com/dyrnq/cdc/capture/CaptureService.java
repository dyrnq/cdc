package com.dyrnq.cdc.capture;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.noear.solon.Solon;
import org.noear.solon.annotation.Component;
import org.noear.solon.annotation.Inject;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;
import org.noear.solon.core.bean.LifecycleBean;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.mysql.GtidSet;
import com.dyrnq.cdc.mysql.MySqlBinlogSource;
import com.dyrnq.cdc.mysql.MySqlSourceConfig;
import com.dyrnq.cdc.mysql.PartialJsonMode;
import com.dyrnq.cdc.mysql.TableSchema;
import com.dyrnq.cdc.mysql.TableSchemaCache;
import com.dyrnq.cdc.spi.JdbcUrls;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.ha.ElectionConnectionState;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeaderElectorContext;
import com.dyrnq.cdc.spi.ha.LeaderElectorFactory;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.log.CdcLog;
import com.dyrnq.cdc.spi.mq.MqFactory;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreFactory;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;

/**
 * Main service of the capture side: wires binlog capture, offset resume and MQ delivery together.
 *
 * <p>Threading model:
 * <pre>
 * binlog thread ──(bounded queue)──▶ publisher thread ──▶ MQ producer
 * </pre>
 *
 * <p>The queue is bounded: when it fills up the binlog thread blocks, TCP backpressure reaches
 * MySQL, and the source binlog piles up server-side — <b>slow is fine, losing data is not</b>.
 *
 * <p><b>Deployment modes</b>:
 * <ul>
 *     <li><b>single instance</b> (default): the process captures the stream right away, the offset
 *         is kept in a local file;</li>
 *     <li><b>HA</b> ({@code cdc.capture.ha.elector=zookeeper}, or any other election backend):
 *         several replicas of the same job compete for a lock. The winner captures the stream, the
 *         others stay in standby; when the winner disappears, one of them takes over at the offset
 *         of the shared storage. The mode is on as soon as an election backend is configured (it
 *         can be forced with {@code cdc.capture.ha.enabled}), and the offset storage has to be
 *         <b>shared</b> in this mode (e.g. {@code cdc.capture.offset-store=jdbc}), otherwise the
 *         new leader would not know where the stream stopped.</li>
 * </ul>
 *
 * <p><b>Extension points</b>: the message queue, the offset storage and the leader election are
 * Java SPI implementations (see {@code cdc-spi}), so a queue for RocketMQ or a storage for
 * ZooKeeper, etcd or Redis is added by dropping a jar into the classpath.
 *
 * <p>The capture does not start with the application: {@link #startCapture()} is called when the
 * application is up, that is when the server of the application is bound. An application that cannot
 * bind its port must not read a single change.
 */
@Component
public class CaptureService implements LifecycleBean {

    private static final Logger LOG = Logger.getLogger(CaptureService.class.getName());

    /**
     * Time to wait for the publisher thread to drain the queue during shutdown (milliseconds).
     */
    private static final long DRAIN_TIMEOUT_MS = 15_000L;

    /**
     * The namespace of the options of the offset storage.
     */
    private static final String OFFSET_OPTIONS = "cdc.capture.offset-options";

    /**
     * The namespace of the options of the leader election.
     */
    private static final String HA_OPTIONS = "cdc.capture.ha.options";

    /**
     * The namespace of the options of the message queue.
     */
    private static final String MQ_OPTIONS = "cdc.capture.mq.options";

    /**
     * The statements that tell the current binlog position of the source.
     *
     * <p>MySQL 8.4 removed {@code SHOW MASTER STATUS} and renamed it to {@code SHOW BINARY LOG
     * STATUS}; MySQL 5.7 and 8.0 only know the old one. Both are asked for, so that the capture
     * reads the position of the source whatever its version is.
     */
    private static final String[] CURRENT_OFFSET_STATEMENTS = {"SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"};

    /**
     * The error of MySQL when a statement does not exist (the syntax error).
     */
    private static final int ERROR_SYNTAX = 1064;

    /**
     * The number of takeovers that have to fail in a row before a standby is not ready any more.
     *
     * <p>A takeover can fail for a short moment (the source is restarting, the network is busy):
     * the standby is still ready, the next attempt may succeed. When the failures pile up, the
     * standby is not waiting for a leader any more, it is broken.
     */
    static final int READY_TAKEOVER_FAILURES = 3;

    /**
     * A binlog file of the source.
     *
     * @param name the name of the file
     * @param size the size of the file on the disk (bytes)
     */
    public record BinlogFile(String name, long size) {}

    @Inject
    private CaptureConfig config;

    /**
     * The raw configuration; the options of the SPI implementations are read from it.
     */
    private volatile Props props;

    private final AtomicLong enqueued = new AtomicLong();

    private final AtomicLong batches = new AtomicLong();

    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile BlockingQueue<RecordBatch> queue;

    private volatile TableSchemaCache schemaCache;

    private volatile MySqlBinlogSource source;

    private volatile MqProducer producer;

    private volatile CapturePublisher publisher;

    private volatile OffsetStore offsetStore;

    private volatile LeaderElector election;

    private volatile Thread haThread;

    private volatile Thread haHeartbeatThread;

    /**
     * The signal that wakes the election loop up when the state of the election changes.
     *
     * <p>The backends that can watch their election tell the capture when the leadership was taken
     * or given back, and the loop checks the lock at once instead of waiting for its next poll.
     * The poll stays the safety net.
     */
    private final ElectionSignal electionSignal = new ElectionSignal();

    /**
     * Whether the backend of the election tells the changes of the lock.
     *
     * <p>When it does, the capture checks the lock as soon as it is told that it changed, and it
     * does not have to wait for the next poll. When it does not, the capture polls.
     */
    private volatile boolean electionNotifies = false;

    /**
     * The state of the connection to the backend of the election.
     *
     * <p>It is the state that says whether the leadership can still be held: the backends whose
     * lock is released by the failure of the connection itself lose it with the connection, while
     * the backend of zookeeper holds an ephemeral node that stays as long as its session stays
     * alive.
     */
    private volatile ElectionConnectionState electionConnectionState = ElectionConnectionState.UNKNOWN;

    private volatile String startOffsetDesc = "";

    private volatile String sourceId = "";

    private volatile String lockName = "";

    private volatile boolean leader = false;

    /**
     * What this process is doing right now.
     *
     * <p>The role says whether the process is the leader or a standby; the phase says what it is
     * doing with that role (it waits for the leader, it takes over, it captures, or it lost the
     * leadership).
     */
    private volatile CapturePhase phase = CapturePhase.WAITING;

    /**
     * The moment the role changed (epoch millis): the moment the process became the leader, or
     * the moment it went back to standby.
     */
    private volatile long roleSince = System.currentTimeMillis();

    /**
     * The moment of the last election attempt (epoch millis).
     */
    private volatile long lastElectionAt = 0;

    /**
     * The reason of the last failure of the election itself (the lock could not be taken, the
     * election could not be verified).
     */
    private volatile String lastElectionError = "";

    /**
     * The number of the election attempts.
     */
    private final AtomicLong electionAttempts = new AtomicLong();

    /**
     * The takeovers that failed in a row.
     *
     * <p>A standby waits for the leader: that is what it is supposed to do. A standby whose
     * takeover keeps failing is not waiting for a leader, it is broken (the source does not
     * answer, the offset storage is not usable), and only an operator can fix it.
     */
    private final AtomicInteger takeoverFailures = new AtomicInteger();

    /**
     * The reason of the last takeover that failed.
     */
    private volatile String takeoverError = "";

    private volatile Env env;

    /**
     * Solon hands the context over before {@link #start()} is called; the raw configuration is
     * needed to read the free form options of the SPI implementations.
     *
     * @param ctx the context of the application
     */
    @Override
    public void setAppContext(AppContext ctx) {
        this.props = ctx == null ? null : ctx.cfg();
    }

    /**
     * The configuration of the capture.
     *
     * @param config the configuration
     */
    void setConfig(CaptureConfig config) {
        this.config = config;
    }

    /**
     * Marks the capture as started.
     *
     * <p>The capture sets the flag itself when it starts; a test sets it, because the application
     * is not started in a test.
     */
    void markStarted() {
        this.running.set(true);
    }

    /**
     * Sets the offset storage of the capture.
     *
     * <p>The capture creates the storage itself when it starts; a test sets it, because the
     * application is not started in a test.
     *
     * @param store the storage
     */
    void setOffsetStore(OffsetStore store) {
        this.offsetStore = store;
    }

    /**
     * Sets the publisher of the capture.
     *
     * <p>The capture creates the publisher itself when it starts; a test sets it, because the
     * application is not started in a test.
     *
     * @param publisher the publisher
     */
    void setPublisher(CapturePublisher publisher) {
        this.publisher = publisher;
    }

    /**
     * The capture reads nothing when the application starts.
     *
     * <p>The capture starts when {@link #startCapture()} is called, that is when the server of the
     * application is up. The order matters: the connection to the source takes a port of the machine
     * for its source (the kernel gives the ports of the connections to the processes that make them),
     * and the port that the server wants could be one of them. A capture that cannot bind its port
     * dies, and the changes that it had published would be published again by the next one.
     */
    @Override
    public void start() {
        // The capture starts when the application is started: see CaptureApp.
    }

    /**
     * Starts the capture: the source is connected, the offset is resolved and the changes are
     * published to the queue.
     *
     * <p>The method is called once, when the application is up. Calling it again does nothing.
     */
    public synchronized void startCapture() {
        if (this.running.get()) {
            return;
        }
        MySqlSourceConfig sourceConfig = config.toSourceConfig();
        this.env = Env.parse(config.mq.env);
        this.sourceId = resolveStreamId(sourceConfig, config.streamId);
        this.lockName = resolveLockName();
        // The source has to send the whole row: the capture does not start otherwise
        checkRowImage(sourceConfig);
        // The source that compresses its transactions cannot be read at all: the capture does not
        // start either
        checkTransactionCompression(sourceConfig);
        // The source that writes the JSON columns as a difference is read, but a row whose JSON
        // column carries a difference cannot be decoded: the operator has to know it
        checkPartialJson(sourceConfig);
        this.running.set(true);

        this.schemaCache = new TableSchemaCache(
                sourceJdbcUrl(sourceConfig), sourceConfig.getUsername(), sourceConfig.getPassword());

        if (config.ha.haEnabled()) {
            if (config.ha.enabled == null) {
                LOG.info("The HA mode is enabled: the leader election '" + config.ha.effectiveElector()
                        + "' is configured, so the replicas of this job elect one leader among them");
            }
            startHaMode(sourceConfig);
        } else {
            this.offsetStore = config.offsetPersist ? createOffsetStore(sourceConfig) : null;
            if (this.offsetStore != null) {
                // There is only one writer, so the term is started right away
                startTerm(this.offsetStore, () -> resolveStartPosition(sourceConfig));
            } else {
                resolveStartPosition(sourceConfig);
            }
            startPipeline(sourceConfig);
        }
    }

    /**
     * Starts the HA mode: the process does not capture anything until it wins the election.
     *
     * @param sourceConfig the source configuration
     */
    private void startHaMode(MySqlSourceConfig sourceConfig) {
        if (!config.offsetPersist) {
            throw new IllegalStateException("The HA mode requires offset-persist=true: without a stored"
                    + " offset a new leader would not know where the stream stopped");
        }
        this.offsetStore = newOffsetStore(sourceConfig);
        if (!this.offsetStore.shared()) {
            OffsetStore store = this.offsetStore;
            this.offsetStore = null;
            store.close();
            throw new IllegalStateException("The HA mode requires a shared offset storage: the standby has to"
                    + " see the offset of the leader it replaces, the storage '" + store.type() + "' is local to"
                    + " one process. Set cdc.capture.offset-store to jdbc or zookeeper");
        }
        this.election = LeaderElectorFactory.create(
                config.ha.effectiveElector(),
                new LeaderElectorContext(
                        sourceId,
                        lockName,
                        sourceConfig.jdbcUrl(),
                        sourceConfig.getUsername(),
                        sourceConfig.getPassword(),
                        SpiOptions.namespace(props, HA_OPTIONS)));
        // The backends that can watch their election tell the capture when the state of the lock
        // changes: the loop checks it at once instead of waiting for its next poll. The poll stays
        // the safety net, and the notification decides nothing: the loop reads the real state of
        // the election when it wakes up.
        listenToTheElection(this.election);
        // The backends that can tell the state of their connection say it when it changes: the
        // loop gives the leadership up at once when the session of the backend is gone, instead of
        // waiting for its next check.
        listenToTheConnection(this.election);
        // The lease of the leadership has to be renewed in time: a lease that is shorter than the
        // interval of the capture expires before it is renewed, and the capture loses the
        // leadership over and over again.
        checkTheLeaseIsRenewable(this.election.leaseMs(), config.ha.leaseCheckInterval, config.ha.retryInterval);
        if (sourceConfig.getBinlogFilename() != null
                && !sourceConfig.getBinlogFilename().isBlank()) {
            LOG.warning("The binlog-filename is configured (" + sourceConfig.getBinlogFilename()
                    + "): it wins over the shared offset, so the failover would start from a fixed"
                    + " position instead of the position of the previous leader");
        }
        if (sourceConfig.getGtidSet() != null && !sourceConfig.getGtidSet().isBlank()) {
            LOG.info("The gtid-set is configured (" + sourceConfig.getGtidSet()
                    + "): it is the position of the first start, the capture adds the GTIDs it"
                    + " executes to it, so the failover resumes at the shared offset");
        }
        Thread t = new Thread(this::haLoop, "cdc-ha");
        // A daemon thread: a capture that cannot be stopped must not keep the process alive (and
        // its port bound) after the application has stopped.
        t.setDaemon(true);
        this.haThread = t;
        t.start();
        // The heartbeat renews the lease of the leadership on a thread of its own: the election
        // loop is blocked while the capture takes over, and the lease of a busy leader would
        // expire.
        Thread h = new Thread(this::haHeartbeat, "cdc-ha-heartbeat");
        h.setDaemon(true);
        this.haHeartbeatThread = h;
        h.start();
        LOG.info("capture started in HA mode: lock=" + lockName + " stream=" + sourceId + " offsetStore="
                + this.offsetStore.type() + " elector=" + config.ha.effectiveElector()
                + (electionNotifies ? " (the changes of the lock are told at once)" : ""));
    }

    /**
     * Listens to the election: the backend tells the capture when the state of the lock changes.
     *
     * <p>The backends that can watch their election (the one of zookeeper watches the nodes of the
     * election) tell it as soon as something changes, so that the loop checks the lock at once
     * instead of waiting for its next poll. The other backends cannot tell a change: they keep the
     * poll, and the capture waits for it as it did before.
     *
     * @param election the election
     */
    void listenToTheElection(LeaderElector election) {
        boolean notified = election.addListener(reason -> {
            LOG.info("The election changed (" + reason + "), the capture checks the lock at once");
            electionSignal.signal();
        });
        this.electionNotifies = notified;
    }

    /**
     * Listens to the connection of the backend of the election.
     *
     * <p>The state of the connection says whether the leadership can still be held:
     *
     * <ul>
     *     <li>a <b>disconnection</b> is a temporary failure: the lock of the backends that survive
     *     it (the ephemeral node of zookeeper) can still be held, so the capture keeps the
     *     leadership and says what happened. It does not give the leadership up, because nobody
     *     else can take it while the lock is there;</li>
     *     <li>the <b>loss of the session</b> is the end of the leadership: the capture gives it up
     *     at once instead of waiting for its next check.</li>
     * </ul>
     *
     * <p>The listener does not change the role of the process by itself: it wakes the election loop
     * up, and the loop reads the real state of the election (the lock is checked again). That is
     * what keeps the notification from racing with a takeover that is running.
     *
     * @param election the election
     */
    void listenToTheConnection(LeaderElector election) {
        // the backend knows the state of its connection before it tells anything: the client may
        // have been connected already when the listener was registered
        this.electionConnectionState = election.connectionState();
        election.addConnectionListener((state, reason) -> {
            this.electionConnectionState = state;
            switch (state) {
                case LOST:
                    LOG.severe("The connection of the election is lost (" + reason
                            + "), the capture gives the leadership up at once");
                    break;
                case DISCONNECTED:
                    LOG.warning("The connection of the election is broken (" + reason
                            + "), the capture keeps the leadership as long as the session of the backend"
                            + " is alive");
                    break;
                case CONNECTED:
                    LOG.info("The connection of the election is back (" + reason + ")");
                    break;
                default:
                    LOG.info("The state of the connection of the election is unknown (" + reason + ")");
                    break;
            }
            electionSignal.signal();
        });
    }

    /**
     * Whether the leadership is lost for good: the session of the backend is gone.
     *
     * <p>The backends whose lock is released by the failure of the connection itself do not have
     * to tell it: their lock is gone with the connection, and the check of the lock says so. The
     * backend of zookeeper holds an ephemeral node that outlives a broken connection, so it tells
     * when the session is gone: that is the end of the leadership.
     *
     * @return whether the leadership cannot be held any more
     */
    boolean theLeadershipIsLost() {
        LeaderElector e = this.election;
        if (e != null && e.connectionState() == ElectionConnectionState.LOST) {
            return true;
        }
        return this.electionConnectionState == ElectionConnectionState.LOST;
    }

    /**
     * The state of the connection to the backend of the election.
     *
     * <p>The backend is the one that knows it: the capture asks it, and it falls back on the last
     * state it was told when the backend does not tell any.
     *
     * @return the state of the connection
     */
    ElectionConnectionState connectionState() {
        LeaderElector e = this.election;
        if (e != null) {
            ElectionConnectionState state = e.connectionState();
            if (state != ElectionConnectionState.UNKNOWN) {
                return state;
            }
        }
        return this.electionConnectionState;
    }

    /**
     * Waits for a change of the election, or for the time of the poll to be over.
     *
     * @param timeoutMs how long the wait lasts when nothing happens
     * @return whether a change was told while the wait lasted
     */
    boolean awaitTheElectionChange(long timeoutMs) {
        return electionSignal.await(timeoutMs);
    }

    /**
     * The election loop: take the lock, capture, verify the lock, repeat.
     *
     * <p>The loop follows the role of the capture ({@link #leader}), and not the flag of the
     * election: the heartbeat can find out that the leadership was lost (the lease was taken over)
     * while the loop is busy, and the pipeline has to be torn down in that case. The role of the
     * capture is the one that says whether the pipeline runs.
     *
     * <p>The loop waits on the {@link ElectionSignal} instead of sleeping: a backend that tells
     * that the state of the election changed wakes the loop up, and the lock is checked at once
     * instead of one poll later. The wait is bounded by the interval of the poll all the same, so
     * a backend that cannot tell anything (or a notification that is lost) costs one poll interval
     * and nothing more.
     */
    private void haLoop() {
        while (running.get()) {
            try {
                if (this.leader) {
                    if (theLeadershipIsLost()) {
                        // The session of the backend is gone: the lock cannot be held any more,
                        // whatever the check of the lock says. The capture gives the leadership up
                        // at once instead of waiting for the next check.
                        LOG.warning("The session of the election is lost, going back to standby");
                        becomeStandby();
                        continue;
                    }
                    CapturePublisher p = this.publisher;
                    if (p != null && p.isFenced()) {
                        Throwable reason = p.lastError();
                        LOG.severe("The offset write was refused, the capture goes back to standby: "
                                + (reason == null ? "another leader has taken over" : reason.getMessage()));
                        becomeStandby();
                        continue;
                    }
                    if (!election.verify()) {
                        LOG.warning("The leadership was lost, going back to standby");
                        becomeStandby();
                        continue;
                    }
                    awaitTheElectionChange(config.ha.leaseCheckInterval);
                } else {
                    // Every attempt of the election is counted and dated: the operator has to see
                    // that the process tries, and when it tried for the last time.
                    noteTheElectionAttempt();
                    if (election.tryAcquire()) {
                        becomeLeader();
                    } else {
                        // Another leader holds the lock: this process is a standby and it waits for
                        // the leader, which is what it is supposed to do. The takeovers that failed
                        // before are forgotten: they are not the state of this process any more.
                        this.phase = CapturePhase.WAITING;
                        forgetTheTakeoverFailures();
                        awaitTheElectionChange(config.ha.retryInterval);
                    }
                }
            } catch (Exception e) {
                // The election itself failed (the lock could not be taken, the election could not
                // be verified): the reason is kept, so that the status does not look like a
                // standby that simply waits.
                noteTheElectionFailure(e);
                LOG.log(Level.WARNING, "Error in the election loop: " + e.getMessage(), e);
                awaitTheElectionChange(config.ha.retryInterval);
            }
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
        }
    }

    /**
     * The heartbeat of the leadership: it renews the lease of the leader.
     *
     * <p>The election loop renews the lease as well, but it is blocked while the capture takes
     * over: it reads the offset, it asks the source for its position, it connects to the broker.
     * A takeover that lasts longer than the lease would let a standby in while the candidate is
     * still taking over, and the two would capture the same stream.
     *
     * <p>The heartbeat runs on a thread of its own, so that the lease of a leader that is busy is
     * renewed all the same. It renews the lease of the backend (the key of redis, the session of
     * the database, the node of zookeeper) and it checks that the leadership is still held: a
     * leadership that was lost is noticed here first, and the election loop goes back to standby.
     */
    private void haHeartbeat() {
        while (running.get()) {
            LeaderElector e = this.election;
            if (e != null && e.isLeader()) {
                try {
                    e.verify();
                } catch (Exception ex) {
                    LOG.log(Level.FINE, "The heartbeat of the leadership failed: " + ex.getMessage(), ex);
                }
            }
            sleepQuietly(config.ha.leaseCheckInterval);
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
        }
    }

    /**
     * Checks that the lease of the leadership is renewed in time.
     *
     * <p>The lease of the backend (the key of redis, the session of the database, the node of
     * zookeeper) is renewed every time the capture verifies its leadership, and the connection of
     * a standby is used every time it tries to take the lock. When the lease is not longer than
     * those intervals, it expires before it is renewed: the leadership is lost over and over
     * again, and the stream is interrupted every time.
     *
     * @param leaseMs         the lease of the backend ({@code 0} when it has none)
     * @param checkIntervalMs how often the capture verifies its leadership
     * @param retryIntervalMs how often a standby tries to take the lock
     * @throws IllegalStateException when the lease cannot be renewed in time
     */
    static void checkTheLeaseIsRenewable(long leaseMs, long checkIntervalMs, long retryIntervalMs) {
        if (leaseMs <= 0) {
            return;
        }
        long interval = Math.max(checkIntervalMs, retryIntervalMs);
        if (leaseMs <= interval) {
            throw new IllegalStateException("The lease of the leadership (" + leaseMs + "ms) is not longer than the"
                    + " interval of the capture (" + interval + "ms): the lease expires before it is renewed,"
                    + " and the leadership is lost over and over again. Set cdc.capture.ha.lease-check-interval and"
                    + " cdc.capture.ha.retry-interval to values that are clearly shorter than the lease of the"
                    + " backend (cdc.capture.ha.options.lease-ms).");
        }
        if (leaseMs < 2 * interval) {
            LOG.warning("The lease of the leadership (" + leaseMs + "ms) is not twice the interval of the capture ("
                    + interval + "ms): a pause of the process (a long garbage collection, a suspended"
                    + " machine) would cost the leadership");
        }
    }

    /**
     * Takes over the capture after winning the election.
     */
    private void becomeLeader() {
        if (!running.get()) {
            election.release();
            return;
        }
        // The lock is taken: the capture takes over (it reads the offset of the storage and it
        // connects to the source). The phase says so, so that the status does not look like a
        // standby that waits for the leader.
        noteTheTakeoverStarted();
        try {
            MySqlSourceConfig sourceConfig = config.toSourceConfig();
            // The offset is read before the term is started: a storage that holds a broken offset
            // must not be written to before the policy of a corrupted offset has been applied
            // (the term of the ZooKeeper storage writes the payload of the offset).
            //
            // The leadership is verified before the term is started: the resolution of the position
            // takes a while, and the leadership can be lost in the middle of it. A process that
            // lost it must not take the term: the epoch it would write there is the fencing token
            // of the storage, and it would fence the leader that took over in the meantime out.
            //
            // The lock of the election is given to the storage: the storage checks it in the same
            // operation that takes the fencing token, so that the check cannot be overtaken by a
            // takeover that happens in the middle of it.
            long epoch = startTerm(
                    offsetStore, () -> resolveStartPosition(sourceConfig), this::stillLeader, election.lock());
            // The pipeline is started only when the leadership is still held: its start takes a
            // while too (the producer connects to the broker), and a process that lost the
            // leadership in the middle of it would publish rows that the new leader publishes as
            // well.
            if (!stillLeader()) {
                LOG.warning("The leadership was lost while the capture was taking over: the capture stays in standby");
                this.leader = false;
                noteTheLeadershipLost();
                rollbackPipeline();
                election.release();
                // Another leader holds the lock: the takeover did not fail, it was lost.
                forgetTheTakeoverFailures();
                return;
            }
            this.leader = true;
            this.roleSince = System.currentTimeMillis();
            // The takeover succeeded: the failures of the attempts before do not describe this
            // process any more (it may become a standby again later).
            forgetTheTakeoverFailures();
            // The term is taken: the leadership is really acquired now. The log says so before
            // the pipeline comes up (that takes a while), so that the log of the election (the
            // lock was taken) and the log of the leadership (the term is taken) do not tell the
            // same thing twice.
            LOG.info("Acquired the leadership: lock=" + lockName + " epoch=" + epoch + " start offset="
                    + startOffsetDesc);
            startPipeline(sourceConfig);
        } catch (LeadershipLostException e) {
            // The leadership was lost while the position was resolved: the term of the shared
            // storage was not taken, so the leader that took over keeps its fencing token.
            LOG.info("The leadership was lost while the capture was taking over: the capture stays in standby");
            this.leader = false;
            noteTheLeadershipLost();
            rollbackPipeline();
            election.release();
            // Another leader holds the lock: the takeover did not fail, it was lost.
            forgetTheTakeoverFailures();
        } catch (OffsetFencedException e) {
            // The lock of the election is not held anymore: the storage refused to take the
            // fencing token of the term, so the leader that holds the leadership keeps it. The
            // token would have fenced that leader out.
            LOG.info("The leadership was lost while the capture was taking over: the capture stays in standby");
            this.leader = false;
            noteTheLeadershipLost();
            rollbackPipeline();
            election.release();
            // Another leader holds the lock: the takeover did not fail, it was lost.
            forgetTheTakeoverFailures();
        } catch (PurgedBinlogException e) {
            // The start position is not on the source any more: the window is lost, and every
            // replica of the group fails the same way (they share the offset). The capture
            // stops instead of trying again and again.
            LOG.log(Level.SEVERE, "The capture stops: " + e.getMessage(), e);
            this.leader = false;
            // The loop of the election does not try again: the capture is stopping, and every
            // attempt would log the same reason again. The shutdown that is on its way takes
            // the election away, so an attempt that comes after it would fail with a null
            // pointer instead of the real reason.
            this.running.set(false);
            LeaderElector elector = this.election;
            if (elector != null) {
                elector.release();
            }
            noteTheTakeoverFailure(e);
            Solon.stop(1);
        } catch (OffsetStoreResetException e) {
            // The offset storage has been reset: the capture does not know where it is, so it
            // does not take over. The reason is in the log, and the takeover is tried again: the
            // capture resumes by itself once the operator has repaired the storage.
            LOG.log(Level.SEVERE, "The capture does not take over: " + e.getMessage(), e);
            this.leader = false;
            rollbackPipeline();
            election.release();
            noteTheTakeoverFailure(e);
            sleepQuietly(config.ha.retryInterval);
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Failed to take over the capture: " + e.getMessage(), e);
            this.leader = false;
            // The steps of the pipeline that came up are undone: a takeover that fails must not
            // leave a producer, a publisher thread or a source behind.
            rollbackPipeline();
            election.release();
            noteTheTakeoverFailure(e);
            // The loop of the election waits before it tries again: a takeover that fails right
            // away (a storage that is not usable, a source that does not answer) must not spin.
            sleepQuietly(config.ha.retryInterval);
        }
    }

    /**
     * Notes that a takeover failed.
     *
     * <p>The failures are counted: a standby whose takeover keeps failing cannot do the work it
     * has to do, and the readiness has to say so.
     *
     * @param failure the reason of the failure
     */
    void noteTheTakeoverFailure(Exception failure) {
        this.takeoverFailures.incrementAndGet();
        this.takeoverError = String.valueOf(failure.getMessage());
    }

    /**
     * Notes that the capture takes over: it holds the lock of the election, it reads the offset
     * of the storage and it connects to the source.
     */
    void noteTheTakeoverStarted() {
        this.phase = CapturePhase.TAKING_OVER;
    }

    /**
     * Notes that the capture captures: the pipeline is up.
     */
    void noteTheCaptureStarted() {
        this.phase = CapturePhase.CAPTURING;
    }

    /**
     * Notes that the leadership is lost: the capture does not capture any more.
     */
    void noteTheLeadershipLost() {
        this.phase = CapturePhase.FENCED;
        this.roleSince = System.currentTimeMillis();
    }

    /**
     * Notes an attempt of the election.
     *
     * <p>The attempts are counted and dated: the operator has to see that the process tries, and
     * when it tried for the last time.
     */
    void noteTheElectionAttempt() {
        this.electionAttempts.incrementAndGet();
        this.lastElectionAt = System.currentTimeMillis();
    }

    /**
     * Notes that the election itself failed (the lock could not be taken, the election could not
     * be verified).
     *
     * @param failure the reason of the failure
     */
    void noteTheElectionFailure(Exception failure) {
        this.lastElectionError = String.valueOf(failure.getMessage());
    }

    /**
     * Forgets the failures of the takeovers.
     *
     * <p>Another leader holds the lock: this process is a standby and it waits for the leader.
     * What happened before is not its state any more.
     */
    void forgetTheTakeoverFailures() {
        this.takeoverFailures.set(0);
        this.takeoverError = "";
    }

    /**
     * @return whether this process still holds the leadership and is still running
     */
    private boolean stillLeader() {
        if (!running.get()) {
            return false;
        }
        return election.verify();
    }

    /**
     * Gives the capture up (the lock was lost): the queued batches are dropped, the new leader
     * replays them from the shared offset.
     */
    private void becomeStandby() {
        this.leader = false;
        // The leadership is lost: the process does not capture any more. The phase says so until
        // the election loop tries again (it waits for the leader, or it takes over).
        noteTheLeadershipLost();
        rollbackPipeline();
        election.release();
        LOG.info("Back to standby");
    }

    /**
     * Undoes the steps of the pipeline that came up.
     *
     * <p>It is called when the capture goes back to standby and when a takeover fails: the source
     * is stopped, the publisher is stopped without draining the queue (the batches of the term
     * are dropped, the next leader replays them from the shared offset) and the producer is
     * closed.
     */
    private void rollbackPipeline() {
        MySqlBinlogSource s = this.source;
        CapturePublisher p = this.publisher;
        MqProducer prod = this.producer;
        BlockingQueue<RecordBatch> q = this.queue;
        this.source = null;
        this.publisher = null;
        this.producer = null;
        rollbackPipelineParts(s, p, prod, q);
    }

    /**
     * Undoes the steps of the pipeline that came up and empties the queue of the term.
     *
     * @param source    the source of the binlog, {@code null} when it was not started
     * @param publisher the publisher, {@code null} when it was not started
     * @param producer  the producer of the queue, {@code null} when it was not created
     * @param queue     the queue of the batches of the term, {@code null} when there is none
     */
    static void rollbackPipelineParts(
            MySqlBinlogSource source,
            CapturePublisher publisher,
            MqProducer producer,
            BlockingQueue<RecordBatch> queue) {
        stopPipelineParts(source, publisher, producer, false);
        if (queue != null) {
            queue.clear();
        }
    }

    /**
     * Starts the capture pipeline (binlog thread + publisher).
     *
     * @param sourceConfig the source configuration
     */
    private void startPipeline(MySqlSourceConfig sourceConfig) {
        if (!running.get()) {
            return;
        }
        try {
            startPipelineSteps(sourceConfig);
        } catch (RuntimeException e) {
            // A step of the start failed: the steps that came up are undone. A takeover that
            // fails must not leave a producer, a publisher thread or a source behind: the next
            // takeover starts a pipeline of its own, and the leftovers would publish the rows of
            // a term that does not exist.
            rollbackPipeline();
            throw e;
        }
        // The pipeline is up: the capture captures.
        noteTheCaptureStarted();
        LOG.info("capture started: " + sourceConfig.getHost() + ":" + sourceConfig.getPort()
                + " stream=" + sourceId
                + " serverId=" + sourceConfig.getServerId()
                + " mq=" + config.mq.type + " env=" + env
                + " offsetStore=" + (offsetStore == null ? "none" : offsetStore.type())
                + " start offset=" + startOffsetDesc
                + " queueSize=" + config.queueSize
                + " keyStrategy=" + sourceConfig.getKeyStrategy()
                + " filter=" + describeFilter(sourceConfig));
    }

    /**
     * Starts the parts of the pipeline: the producer of the queue, the publisher and the source of
     * the binlog.
     *
     * @param sourceConfig the source configuration
     */
    private void startPipelineSteps(MySqlSourceConfig sourceConfig) {
        try {
            this.producer = MqFactory.createProducer(
                    config.mq.type, config.toMqContext(mqOptions()), CaptureConfig.Mq.TYPE_KEY);
        } catch (RuntimeException e) {
            LOG.log(Level.SEVERE, "Failed to create the MQ producer", e);
            throw e;
        }

        // Every leadership term gets its own queue: the batches of a term that lost the
        // leadership must not be delivered by the term that took over. They belong to the
        // position of the previous term, so delivering them would move the offset of the new
        // term backwards - and the write would be rejected by the fencing of the epoch.
        this.queue = new ArrayBlockingQueue<>(Math.max(16, config.queueSize));

        this.publisher = new CapturePublisher(queue, producer, env, offsetStore, config.progressLogIntervalMs);
        this.publisher.start();

        this.source = new MySqlBinlogSource(
                sourceConfig, schemaCache, this::onRecords, new MySqlBinlogSource.StateListener() {
                    @Override
                    public void onConnected() {
                        LOG.info("binlog connected");
                    }

                    @Override
                    public void onDisconnected(Throwable cause) {
                        LOG.log(
                                Level.WARNING,
                                "binlog disconnected: " + (cause == null ? "unknown" : cause.getMessage()),
                                cause);
                    }

                    @Override
                    public void onPurgedBinlog(Throwable cause) {
                        // The capture cannot go on: the increments that were written after the
                        // position are not on the source any more. The process goes away instead
                        // of staying up with its port bound and nothing captured - an
                        // orchestrator that sees a healthy process would not know that the
                        // capture is dead.
                        LOG.log(
                                Level.SEVERE,
                                "The capture stops: the binlog of the position is not on the source any more ("
                                        + (cause == null ? "unknown" : cause.getMessage())
                                        + "). The rows of the window have to be loaded again (a snapshot of the"
                                        + " source) before the capture goes on.",
                                cause);
                        Solon.stop(1);
                    }

                    @Override
                    public boolean confirmPurgedBinlog(Throwable cause, String file) {
                        return CaptureService.this.confirmPurgedBinlog(file);
                    }
                });
        this.source.start();
    }

    /**
     * Renders the filter of the capture for the log.
     *
     * <p>The filter is the part of the configuration that is the easiest to get wrong: a capture
     * that reads nothing looks exactly like a capture that has nothing to read.
     *
     * @param sourceConfig the source configuration
     * @return the filter, for the log
     */
    private static String describeFilter(MySqlSourceConfig sourceConfig) {
        StringBuilder sb = new StringBuilder(80);
        sb.append("databases=")
                .append(
                        sourceConfig.getIncludeDatabases().isEmpty()
                                ? "all"
                                : String.join(",", sourceConfig.getIncludeDatabases()));
        if (!sourceConfig.getExcludeDatabases().isEmpty()) {
            sb.append(" except=").append(String.join(",", sourceConfig.getExcludeDatabases()));
        }
        if (!sourceConfig.getIncludeTables().isEmpty()) {
            sb.append(" tables=").append(String.join(",", sourceConfig.getIncludeTables()));
        }
        if (!sourceConfig.getExcludeTables().isEmpty()) {
            sb.append(" exceptTables=").append(String.join(",", sourceConfig.getExcludeTables()));
        }
        return sb.toString();
    }

    /**
     * Stops the capture pipeline.
     *
     * @param drain whether the batches that are still queued have to be delivered; {@code false}
     *              discards them (the next leader replays them from the shared offset)
     */
    private void stopPipeline(boolean drain) {
        MySqlBinlogSource s = this.source;
        CapturePublisher p = this.publisher;
        MqProducer prod = this.producer;
        this.source = null;
        this.publisher = null;
        this.producer = null;
        stopPipelineParts(s, p, prod, drain);
    }

    /**
     * Stops the parts of the pipeline.
     *
     * @param source    the source of the binlog, {@code null} when it was not started
     * @param publisher the publisher, {@code null} when it was not started
     * @param producer  the producer of the queue, {@code null} when it was not created
     * @param drain     whether the batches that are still queued have to be delivered
     */
    static void stopPipelineParts(
            MySqlBinlogSource source, CapturePublisher publisher, MqProducer producer, boolean drain) {
        if (source != null) {
            source.stop();
        }
        if (publisher != null) {
            publisher.stop(DRAIN_TIMEOUT_MS, drain);
        }
        if (producer != null) {
            try {
                producer.flush();
                producer.close();
            } catch (Exception e) {
                LOG.log(Level.WARNING, "Failed to close the MQ producer", e);
            }
        }
    }

    @Override
    public void stop() {
        // The JDK closes the handlers of the log when the JVM shuts down, and it does it in
        // parallel with this method: the handler is put back, otherwise the lines below would be
        // dropped without any error.
        CdcLog.ensureConsoleHandler();
        LOG.info("capture is shutting down ...");
        this.running.set(false);
        // The role and the publisher are taken over before the pipeline is stopped: the pipeline
        // drops the reference to the publisher, and the shutdown line needs its counters.
        boolean wasLeader = this.leader;
        this.leader = false;
        CapturePublisher p = this.publisher;
        Thread t = this.haThread;
        if (t != null) {
            this.haThread = null;
            t.interrupt();
            try {
                t.join(10_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        Thread h = this.haHeartbeatThread;
        if (h != null) {
            this.haHeartbeatThread = null;
            h.interrupt();
            try {
                h.join(10_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        stopPipeline(true);
        LeaderElector e = this.election;
        if (e != null) {
            this.election = null;
            e.close();
        }
        OffsetStore store = this.offsetStore;
        if (store != null) {
            this.offsetStore = null;
            store.close();
        }
        TableSchemaCache cache = this.schemaCache;
        if (cache != null) {
            cache.close();
        }
        LOG.info("capture stopped: published=" + (p == null ? 0 : p.publishedCount())
                + " publishFailures=" + (p == null ? 0 : p.failureCount())
                + " enqueued=" + enqueued.get()
                + " batches=" + batches.get()
                + " role=" + (config.ha.haEnabled() ? (wasLeader ? "leader" : "standby") : "standalone"));
    }

    /**
     * Creates the offset storage of the single instance mode.
     *
     * <p>The term is not started here: the start position is resolved first, so that a storage
     * that holds a broken offset is seen before anything is written to it.
     *
     * @param sourceConfig the source configuration
     * @return the storage
     */
    private OffsetStore createOffsetStore(MySqlSourceConfig sourceConfig) {
        return newOffsetStore(sourceConfig);
    }

    /**
     * Creates the offset storage of the configured type.
     *
     * <p>The implementation is looked up with the Java SPI, so a jar on the classpath (zookeeper,
     * etcd, redis, ...) contributes its own implementation. The options of the implementation come
     * from {@code cdc.capture.offset-options.*}.
     *
     * @param sourceConfig the source configuration
     * @return the storage
     */
    private OffsetStore newOffsetStore(MySqlSourceConfig sourceConfig) {
        OffsetStoreContext context =
                newOffsetStoreContext(sourceId, sourceConfig, SpiOptions.namespace(props, OFFSET_OPTIONS));
        return OffsetStoreFactory.create(config.offsetStore, context);
    }

    /**
     * The context of the offset storage.
     *
     * <p>The identity of the stream is the key of the offset: the storage is asked under the name
     * of the stream, and not under the address of the source. The address of the source changes
     * when the source moves, and the offset of the stream has to be found anyway.
     *
     * @param streamId     the identity of the stream
     * @param sourceConfig the source configuration
     * @param options      the options of the implementation
     * @return the context
     */
    static OffsetStoreContext newOffsetStoreContext(
            String streamId, MySqlSourceConfig sourceConfig, SpiOptions options) {
        return new OffsetStoreContext(
                streamId, sourceConfig.jdbcUrl(), sourceConfig.getUsername(), sourceConfig.getPassword(), options);
    }

    /**
     * The options of the message queue.
     *
     * <p>They are read from {@code cdc.capture.mq.options.*}; every implementation only reads the
     * keys it knows, so a configuration can carry the options of several implementations at the
     * same time.
     *
     * @return the options of the implementation
     */
    private SpiOptions mqOptions() {
        return SpiOptions.namespace(props, MQ_OPTIONS);
    }

    /**
     * @return the name of the lock
     */
    private String resolveLockName() {
        return resolveLockName(config.ha.lockName, sourceId);
    }

    /**
     * The name of the lock of the election.
     *
     * <p>The lock belongs to the stream, and not to the address of the source: a source that moves
     * keeps its lock (the standby of the new address takes over the lock of the old one), and two
     * tasks of the same source do not share it (they would elect one leader for two different
     * offsets).
     *
     * @param configured the configured name of the lock ({@code null} or empty means "the name of
     *                   the stream")
     * @param streamId   the identity of the stream
     * @return the name of the lock
     */
    static String resolveLockName(String configured, String streamId) {
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        return "cdc-capture:" + streamId;
    }

    /**
     * The identity of the stream: the configured one, or the address of the source.
     *
     * <p>The address of the source is only a fallback: it changes when the source moves, and the
     * offset of the stream would then be looked for under another name. The identity is a name
     * for humans, and it is a contract: changing it means another stream.
     *
     * @param sourceConfig the source configuration
     * @param configured   the configured identity of the stream ({@code null} or empty means "the
     *                     address of the source")
     * @return the identity of the stream
     */
    static String resolveStreamId(MySqlSourceConfig sourceConfig, String configured) {
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        String host = sourceConfig.getHost();
        return (host == null ? "" : host) + ":" + sourceConfig.getPort();
    }

    /**
     * Callback of the binlog thread: puts the records of one transaction into the queue as a
     * whole batch.
     *
     * @param records the change records
     */
    private void onRecords(List<CdcRecord> records) {
        BlockingQueue<RecordBatch> q = this.queue;
        if (q == null || records == null || records.isEmpty()) {
            return;
        }
        RecordBatch batch = new RecordBatch(records, currentResumeOffset());
        try {
            // put rather than offer: blocks when the queue is full, which creates backpressure
            q.put(batch);
            enqueued.addAndGet(records.size());
            batches.incrementAndGet();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Computes the resume offset "after this batch".
     *
     * <p>It uses the router's {@code lastPosition} (the next position of the last event), so that a
     * restart does not replay the whole transaction.
     *
     * <p>The GTID is the <b>set</b> of the GTIDs of the transactions that have been committed (not
     * the GTID of the last one): a set is what the server expects when it is asked to send the
     * transactions that are not in it.
     *
     * @return the resume offset
     */
    private BinlogOffset currentResumeOffset() {
        MySqlBinlogSource s = this.source;
        if (s == null) {
            return null;
        }
        String file = s.router().binlogFile();
        if (file == null || file.isBlank()) {
            file = config.mysql.binlogFilename;
        }
        BinlogOffset offset = new BinlogOffset(
                file,
                s.router().lastPosition(),
                s.router().executedGtidSet(),
                s.router().lastEventTs());
        return offset;
    }

    /**
     * Decides which offset to start capturing from.
     *
     * <p>The decision is the one of {@link #resolveStartPosition(MySqlSourceConfig, BinlogOffset)},
     * the case that is left open (nothing configured, nothing stored) asks the server for its
     * current offset ("start from now").
     *
     * <p>An offset storage that <b>cannot be read</b> is not the case that is left open: the
     * policy of a corrupted offset ({@code cdc.capture.offset-corrupt-policy}) decides, and the
     * capture does not fall back to the current position of the source on its own.
     *
     * <p>The position that is decided is <b>checked</b> against the binlog files of the source: a
     * file that has been purged cannot be read, and the connector would fail over and over again
     * without saying why. The policy of a purged binlog
     * ({@code cdc.capture.purged-binlog-policy}) decides instead.
     *
     * @param sourceConfig the source configuration
     */
    private void resolveStartPosition(MySqlSourceConfig sourceConfig) {
        OffsetStore store = this.offsetStore;
        OffsetDecision decision = decideFromStorage(
                store, effectiveOffsetCorruptPolicy(), sourceConfig, () -> earliestServerOffset(sourceConfig));
        if (decision.description() != null) {
            // the policy has decided where the capture starts
            this.startOffsetDesc = decision.description();
            return;
        }
        String description = resolveStartPosition(sourceConfig, decision.saved());
        if (description == null) {
            // Nothing is configured and nothing is stored: the capture starts at the current
            // position of the source, which is on the source by definition.
            //
            // The storage of a stream that is known holds its offset: when it does not, the offset
            // was lost (or the identity of the stream was changed), and the capture would skip
            // every increment that was written in the meantime. The policy of a missing offset
            // decides what happens then.
            checkTheOffsetIsThere(store, effectiveOffsetMissingPolicy(), sourceId);
            if (store != null) {
                LOG.info("The offset storage (" + store.type() + ") holds no offset for the stream " + sourceId
                        + ": the capture starts at the current position of the source, the increments that were"
                        + " written in the meantime are not captured. Set cdc.capture.offset-missing-policy=fail"
                        + " when the offset of this stream has to be there.");
            }
            BinlogOffset now = currentServerOffset(sourceConfig);
            if (now != null) {
                sourceConfig.setBinlogFilename(now.getFile());
                sourceConfig.setBinlogPosition(now.getPosition());
                this.startOffsetDesc = now.getFile() + ":" + now.getPosition() + " (current offset)";
            } else {
                this.startOffsetDesc = "unknown (MySQL will decide once the connection is established)";
            }
            return;
        }
        if (decision.saved() != null) {
            LOG.info("The offset of the stream " + sourceId + " was found in the storage: "
                    + decision.saved().getFile() + ":" + decision.saved().getPosition());
        }
        this.startOffsetDesc = validateStartPosition(sourceConfig, description);
    }

    /**
     * Checks that the offset storage holds the offset of the stream, when the operator says that
     * it has to.
     *
     * <p>A storage that holds <b>no</b> offset is the first start of a capture, and it is also
     * what a storage that was emptied looks like, and what the storage of another stream looks
     * like. The capture cannot tell the two apart: the policy of a missing offset
     * ({@code cdc.capture.offset-missing-policy}) is the declaration of the operator.
     *
     * <p>With the policy {@code fail} the capture does not start: the increments that were written
     * between the last offset and now would be lost, and a capture that loses them silently is
     * worse than a capture that does not start.
     *
     * @param store    the storage ({@code null} when the capture has none: there is no offset that
     *                 could be missing)
     * @param policy   the policy of a missing offset
     * @param sourceId the identity of the stream
     * @throws IllegalStateException when the offset is missing and the policy says that the
     *         capture does not start
     */
    static void checkTheOffsetIsThere(OffsetStore store, CaptureConfig.OffsetMissingPolicy policy, String sourceId) {
        if (store == null || policy != CaptureConfig.OffsetMissingPolicy.FAIL) {
            return;
        }
        throw new IllegalStateException("The offset storage (" + store.type() + ") holds no offset for the stream "
                + sourceId + ": the capture does not start, the increments that were written in the meantime would"
                + " be lost otherwise. Restore the offset of the stream, or declare that the stream is new"
                + " (cdc.capture.offset-missing-policy=latest), or give the capture another stream"
                + " (cdc.capture.stream-id).");
    }

    /**
     * Checks that the source still has the start position, and applies the policy when it does not.
     *
     * <p>The source purges its binlog files: the increments that were written after the start
     * position are then not on the source any more, and the capture cannot read them. The
     * connector asks for a file that does not exist and fails, every three seconds, for ever -
     * the capture never starts, never publishes, and the log holds nothing but the errors of the
     * connector.
     *
     * <p>The check is done in the file/pos mode: in the GTID mode the position is a set of
     * transactions and not a file.
     *
     * @param sourceConfig the source configuration (it is updated with the resolved position)
     * @param description  the description of the position that was decided
     * @return the description of the position the capture starts at
     */
    private String validateStartPosition(MySqlSourceConfig sourceConfig, String description) {
        String file = sourceConfig.getBinlogFilename();
        if (file == null || file.isBlank()) {
            // the GTID mode: the position is a set of transactions, not a file
            return description;
        }
        long position = sourceConfig.getBinlogPosition();
        List<BinlogFile> files = serverBinlogFiles(sourceConfig);
        if (files == null || files.isEmpty()) {
            // the files cannot be read: the capture cannot tell whether the position is there, and
            // it starts anyway (the connector says what it thinks of the position)
            LOG.warning("The binlog files of the source cannot be read: the start position " + file + ":" + position
                    + " cannot be checked");
            return description;
        }
        String reason = missingPosition(files, file, position);
        if (reason == null) {
            return description;
        }

        String configured = config.purgedBinlogPolicy;
        CaptureConfig.PurgedBinlogPolicy policy = config.effectivePurgedBinlogPolicy();
        if (configured != null
                && !configured.isBlank()
                && CaptureConfig.PurgedBinlogPolicy.parse(configured) != policy) {
            LOG.warning("The purged-binlog-policy is unknown (" + configured + "): the policy '"
                    + policy.name().toLowerCase(Locale.ROOT) + "' is applied");
        }
        String resolved = applyPurgedPolicy(
                policy,
                file,
                position,
                reason,
                sourceConfig,
                () -> earliestServerOffset(sourceConfig),
                () -> currentServerOffset(sourceConfig));
        if (resolved != null) {
            return resolved;
        }
        // the policy 'latest' and the source does not tell its current position: the capture
        // starts where the source is, and the connector decides
        BinlogOffset now = currentServerOffset(sourceConfig);
        if (now == null) {
            return "unknown (the source does not tell its current position)";
        }
        sourceConfig.setBinlogFilename(now.getFile());
        sourceConfig.setBinlogPosition(now.getPosition());
        return now.getFile() + ":" + now.getPosition() + " (current offset)";
    }

    /**
     * The reason why the source does not have the position any more.
     *
     * @param files    the binlog files of the source
     * @param file     the file of the position
     * @param position the position in the file
     * @return the reason, {@code null} when the source still has the position
     */
    static String missingPosition(List<BinlogFile> files, String file, long position) {
        String reason = purgedPosition(files, file);
        if (reason != null) {
            return reason;
        }
        BinlogFile found = null;
        for (BinlogFile candidate : files) {
            if (candidate.name().equals(file)) {
                found = candidate;
                break;
            }
        }
        if (position > found.size()) {
            return "the position " + position + " of the binlog file '" + file + "' is past the end of the file ("
                    + found.size() + " bytes), the file is not the one the position was taken from";
        }
        return null;
    }

    /**
     * The reason why the binlog file of the position is not on the source any more.
     *
     * @param files the binlog files of the source
     * @param file  the file of the position
     * @return the reason, {@code null} when the source still has the file
     */
    static String purgedPosition(List<BinlogFile> files, String file) {
        for (BinlogFile candidate : files) {
            if (candidate.name().equals(file)) {
                return null;
            }
        }
        return "the binlog file '" + file + "' is not on the source any more (the oldest file it still has is '"
                + files.get(0).name() + "'), it has been purged";
    }

    /**
     * Asks the source whether the binlog file of the position is still there.
     *
     * <p>The source refuses a binlog file that it does not have any more, and it says so with the
     * error 1236 - which is also what it says when it closes a connection because another
     * replica with the same server_id has connected. The two are told apart by the binlog files
     * of the source: a file that is not in the list any more has been purged, a file that is in
     * it has not.
     *
     * <p>When the files cannot be read (the source does not answer), the capture does not stop:
     * a capture that stops on a suspicion loses the stream, and the source may very well be
     * having a bad day.
     *
     * @param file the binlog file the capture asked for
     * @return {@code true} when the file is really not on the source any more
     */
    private boolean confirmPurgedBinlog(String file) {
        String name = file;
        if (name == null || name.isBlank()) {
            MySqlBinlogSource s = this.source;
            name = s == null ? null : s.router().binlogFile();
        }
        if (name == null || name.isBlank()) {
            // the GTID mode: the position is a set of transactions and not a file
            return false;
        }
        List<BinlogFile> files = serverBinlogFiles(config.toSourceConfig());
        if (files == null || files.isEmpty()) {
            // the files cannot be read: the capture cannot tell, and it goes on
            return false;
        }
        String reason = purgedPosition(files, name);
        if (reason == null) {
            LOG.info("the binlog file '" + name + "' is still on the source: the connection was refused for"
                    + " another reason, the capture reconnects");
            return false;
        }
        LOG.warning("the binlog file of the position is not on the source any more (" + reason + ")");
        return true;
    }

    /**
     * Applies the policy of a start position that the source does not have any more.
     *
     * <p>{@code fail} (the default) refuses to start: the capture stops and says that the binlog
     * of the start position has been purged, so that an operator recovers the window (a snapshot
     * of the source) before the capture goes on. {@code earliest} starts at the oldest binlog file
     * the source still has, {@code latest} starts at the current position of the source - the
     * increments of the window are <b>lost</b> in both cases, which is why they have to be chosen
     * explicitly.
     *
     * @param policy         the policy
     * @param file           the file of the start position
     * @param position       the position of the start position
     * @param reason         why the source does not have the position any more
     * @param sourceConfig   the source configuration (it is updated with the resolved position)
     * @param earliestOffset reads the oldest binlog file of the source
     * @param currentOffset  reads the current position of the source
     * @return the description of the position, {@code null} when the resolution continues (the
     *         {@code latest} policy, when the source does not tell its current position)
     * @throws IllegalStateException when the policy is {@code fail} (the capture does not start)
     */
    static String applyPurgedPolicy(
            CaptureConfig.PurgedBinlogPolicy policy,
            String file,
            long position,
            String reason,
            MySqlSourceConfig sourceConfig,
            Supplier<BinlogOffset> earliestOffset,
            Supplier<BinlogOffset> currentOffset) {
        switch (policy) {
            case EARLIEST -> {
                BinlogOffset earliest = earliestOffset.get();
                if (earliest == null) {
                    throw new IllegalStateException("The start position of the capture is not on the source any more ("
                            + reason + ") and the policy 'earliest' cannot read the oldest binlog file of the source:"
                            + " grant the REPLICATION CLIENT privilege to the account of the capture");
                }
                // the file/pos mode: the GTID set would decide the position otherwise
                sourceConfig.setGtidSet(null);
                sourceConfig.setBinlogFilename(earliest.getFile());
                sourceConfig.setBinlogPosition(earliest.getPosition());
                LOG.severe("The start position of the capture is not on the source any more (" + reason + "): the"
                        + " capture starts at the oldest binlog file of the source (" + earliest.getFile() + ":"
                        + earliest.getPosition() + "), the increments of the window are LOST");
                return earliest.getFile() + ":" + earliest.getPosition()
                        + " (the oldest binlog file of the source: the start position has been purged)";
            }
            case LATEST -> {
                BinlogOffset now = currentOffset.get();
                if (now == null) {
                    // the caller asks the source for its current position
                    return null;
                }
                sourceConfig.setGtidSet(null);
                sourceConfig.setBinlogFilename(now.getFile());
                sourceConfig.setBinlogPosition(now.getPosition());
                LOG.severe("The start position of the capture is not on the source any more (" + reason + "): the"
                        + " capture starts at the current position of the source (" + now.getFile() + ":"
                        + now.getPosition()
                        + "), the increments of the window are LOST");
                return now.getFile() + ":" + now.getPosition()
                        + " (the current position of the source: the start position has been purged)";
            }
            default ->
                throw new PurgedBinlogException(
                        "The start position of the capture is not on the source any more ("
                                + reason
                                + "). The capture does not start: the increments that were written after that position"
                                + " are not in the binlog of the source any more, and they cannot be read."
                                + " Load the rows of the window again (a snapshot of the source), or set"
                                + " cdc.capture.purged-binlog-policy explicitly:"
                                + " 'earliest' starts at the oldest binlog file of the source (the increments of the window are"
                                + " lost),"
                                + " 'latest' starts at the current position of the source (the increments of the window are lost)");
        }
    }

    /**
     * Reads the binlog files of the source.
     *
     * <p>The first file of {@code SHOW BINARY LOGS} is the oldest one that was not purged yet, and
     * the size of a file is the size it has on the disk: a position that is past the end of a file
     * is not a position of that file.
     *
     * @param sourceConfig the source configuration
     * @return the files of the source, {@code null} when they cannot be read
     */
    private List<BinlogFile> serverBinlogFiles(MySqlSourceConfig sourceConfig) {
        try (Connection conn = DriverManager.getConnection(
                        sourceJdbcUrl(sourceConfig), sourceConfig.getUsername(), sourceConfig.getPassword());
                Statement st = conn.createStatement()) {
            List<BinlogFile> files = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SHOW BINARY LOGS")) {
                while (rs.next()) {
                    files.add(new BinlogFile(rs.getString("Log_name"), rs.getLong("File_size")));
                }
            }
            return files;
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Failed to read the binlog files of the source: " + e.getMessage());
            return null;
        }
    }

    /**
     * The URL of the connection to the source.
     *
     * <p>The timeouts of the driver are added when the configuration does not have them. The
     * driver waits for the answer of the server for ever when they are not set (both are 0 by
     * default), and every connection of the capture runs on the path of the takeover of the HA
     * mode: a source that does not answer (a fault of the network, a restart of the server) must
     * not hold the leadership hostage.
     *
     * @param sourceConfig the source configuration
     * @return the URL of the connection
     */
    static String sourceJdbcUrl(MySqlSourceConfig sourceConfig) {
        return JdbcUrls.withTimeouts(sourceConfig.jdbcUrl());
    }

    /**
     * Checks that the source sends the whole row.
     *
     * <p>The source that does not send the whole row ({@code binlog_row_image=MINIMAL}) does not
     * send the columns that did not change: the value of a column that is not in the image of a
     * row is not known, and the landing writes the row as it is - the columns that are not in the
     * image would be overwritten with NULL. The capture does not start in that case: it would
     * publish rows that destroy the values of the destination.
     *
     * <p>The mode that cannot be read (a source that does not answer, a server that does not know
     * the variable) does not stop the capture: the rows are protected anyway, the capture blocks
     * on a row that does not carry the whole image of the row.
     *
     * @param sourceConfig the source configuration
     */
    private void checkRowImage(MySqlSourceConfig sourceConfig) {
        String problem = rowImageProblem(readRowImageMode(sourceConfig));
        if (problem == null) {
            return;
        }
        throw new IllegalStateException(problem + ": the columns that did not change are not in the image of the"
                + " rows, and the landing would overwrite them with NULL. The source has to run with"
                + " binlog_row_image=FULL (SET GLOBAL binlog_row_image='FULL' is enough, and it needs no restart)");
    }

    /**
     * Refuses a source that compresses its transactions.
     *
     * <p>The source that runs with {@code binlog_transaction_compression=ON} writes a whole
     * transaction as one event of the binlog (the type 40), and the rows of the transaction are
     * inside it. The capture cannot read them, so it does not start: it would publish nothing and
     * the position would move past the transactions that it cannot read.
     *
     * @param sourceConfig the source configuration
     */
    private void checkTransactionCompression(MySqlSourceConfig sourceConfig) {
        String problem =
                transactionCompressionProblem(readGlobalVariable(sourceConfig, "binlog_transaction_compression"));
        if (problem == null) {
            return;
        }
        throw new IllegalStateException(problem + ": the rows of a compressed transaction are inside the event of"
                + " the binlog and the capture cannot decode them. Set binlog_transaction_compression=OFF on the"
                + " source (it needs no restart)");
    }

    /**
     * The reason why the source compresses its transactions, {@code null} when it does not.
     *
     * @param mode the mode of the compression of the source (ON or OFF), {@code null} when it is
     *              not known
     * @return the reason, {@code null} when the source does not compress its transactions (and
     *     when the mode is not known: the check cannot be done then)
     */
    static String transactionCompressionProblem(String mode) {
        if (mode == null || mode.isBlank()) {
            // The mode is not known: the check cannot be done (a server before 8.0.20 does not
            // have the option at all, so it cannot compress its transactions)
            return null;
        }
        String value = mode.trim();
        // The option is read with "SELECT @@global.<name>", and the server answers with the
        // number (0 or 1) instead of the name (OFF or ON): the two forms are the same thing.
        if ("OFF".equalsIgnoreCase(value) || "0".equals(value)) {
            return null;
        }
        return "the source compresses its transactions (binlog_transaction_compression=" + value + ")";
    }

    /**
     * The reason why the source does not send the whole row, {@code null} when it does.
     *
     * @param mode the mode of the row image of the source (FULL, MINIMAL or NOBLOB), {@code null}
     *              when it is not known
     * @return the reason, {@code null} when the source sends the whole row (and when the mode is
     *     not known: the check cannot be done then)
     */
    static String rowImageProblem(String mode) {
        if (mode == null || mode.isBlank()) {
            // the mode is not known: the check cannot be done
            return null;
        }
        String value = mode.trim();
        if ("FULL".equalsIgnoreCase(value)) {
            return null;
        }
        return "the source does not send the whole row (binlog_row_image=" + value + ")";
    }

    /**
     * Warns when the source writes the JSON columns as a difference.
     *
     * <p>The source that runs with {@code binlog_row_value_options=PARTIAL_JSON} writes the UPDATE
     * as the "partial" event of the binlog (the type 39), and a JSON column of it can carry the
     * difference between the old and the new document instead of the document itself. The capture
     * reads that event: with {@code cdc.capture.mysql.partial-json=diff} (the default) the
     * difference is decoded and applied to the document of the image before the change, with
     * {@code reject} the row is refused and the capture blocks on it (the row is not lost, it is
     * read again).
     *
     * <p>The option of the source is off by default (its value is empty), so most of the sources do
     * not write those events at all.
     *
     * @param sourceConfig the source configuration
     */
    private void checkPartialJson(MySqlSourceConfig sourceConfig) {
        String mode = config.mysql.partialJson;
        if (!PartialJsonMode.isKnown(mode)) {
            LOG.warning("Unknown mode of the partial JSON '" + mode + "', the mode 'diff' is used");
        }
        String problem = partialJsonProblem(readGlobalVariable(sourceConfig, "binlog_row_value_options"));
        if (problem == null) {
            return;
        }
        if (sourceConfig.getPartialJson() == PartialJsonMode.DIFF) {
            LOG.info(problem + ": the capture decodes the difference and publishes the document it describes"
                    + " (cdc.capture.mysql.partial-json=diff)");
            return;
        }
        LOG.warning(problem + ": the capture reads those UPDATE events, but a row whose JSON column carries a"
                + " difference is refused, so the capture blocks on that row (the row is not lost)."
                + " Set cdc.capture.mysql.partial-json=diff to decode the difference, or set"
                + " binlog_row_value_options='' on the source to write the documents in full");
    }

    /**
     * The reason why the source writes the JSON columns as a difference, {@code null} when it does
     * not.
     *
     * @param value the value of the option on the source (the empty value when it is off)
     * @return the reason, {@code null} when the source writes the documents in full (and when the
     *     value is not known: the check cannot be done then)
     */
    static String partialJsonProblem(String value) {
        if (value == null || value.isBlank()) {
            // The option is off (its default value is the empty one): the source writes the
            // documents in full
            return null;
        }
        return "the source writes the JSON columns as a difference (binlog_row_value_options=" + value.trim() + ")";
    }

    /**
     * The mode of the row image of the source.
     *
     * @param sourceConfig the source configuration
     * @return the mode (FULL, MINIMAL or NOBLOB), {@code null} when it cannot be read
     */
    private String readRowImageMode(MySqlSourceConfig sourceConfig) {
        // The mode that is not known does not stop the capture: the rows are protected anyway, the
        // capture blocks on a row that does not carry the whole image of the row.
        return readGlobalVariable(sourceConfig, "binlog_row_image");
    }

    /**
     * Reads a global variable of the source.
     *
     * @param sourceConfig the source configuration
     * @param name         the name of the variable
     * @return the value, {@code null} when it cannot be read
     */
    private String readGlobalVariable(MySqlSourceConfig sourceConfig, String name) {
        try (Connection conn = DriverManager.getConnection(
                        sourceJdbcUrl(sourceConfig), sourceConfig.getUsername(), sourceConfig.getPassword());
                Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("SELECT @@global." + name)) {
            return rs.next() ? rs.getString(1) : null;
        } catch (SQLException e) {
            // The source does not answer, or it does not know the variable (a server before 5.6):
            // the check cannot be done.
            LOG.log(Level.WARNING, "The " + name + " of the source cannot be read: " + e.getMessage());
            return null;
        }
    }

    /**
     * The policy of a corrupted offset, with a warning when the configuration does not know it.
     *
     * @return the policy
     */
    private CaptureConfig.OffsetCorruptPolicy effectiveOffsetCorruptPolicy() {
        String configured = config.offsetCorruptPolicy;
        CaptureConfig.OffsetCorruptPolicy policy = config.effectiveOffsetCorruptPolicy();
        if (configured != null
                && !configured.isBlank()
                && CaptureConfig.OffsetCorruptPolicy.parse(configured) != policy) {
            LOG.warning("The offset-corrupt-policy is unknown (" + configured + "): the policy '"
                    + policy.name().toLowerCase(Locale.ROOT) + "' is applied");
        }
        return policy;
    }

    /**
     * The policy of an offset that is missing, with a warning when the configuration does not know
     * it.
     *
     * @return the policy
     */
    private CaptureConfig.OffsetMissingPolicy effectiveOffsetMissingPolicy() {
        String configured = config.offsetMissingPolicy;
        CaptureConfig.OffsetMissingPolicy policy = config.effectiveOffsetMissingPolicy();
        if (configured != null
                && !configured.isBlank()
                && CaptureConfig.OffsetMissingPolicy.parse(configured) != policy) {
            LOG.warning("The offset-missing-policy is unknown (" + configured + "): the policy '"
                    + policy.name().toLowerCase(Locale.ROOT) + "' is applied");
        }
        return policy;
    }

    /**
     * The decision of the offset storage: where the capture starts from.
     *
     * @param saved       the offset of the storage, {@code null} when there is none
     * @param description the description of the position, {@code null} when the resolution
     *                    continues (the capture asks the source for its current position)
     */
    record OffsetDecision(BinlogOffset saved, String description) {}

    /**
     * Reads the offset of the storage, or applies the policy of a corrupted offset.
     *
     * <p>A storage that holds an offset that cannot be used is <b>not</b> an empty storage: the
     * capture does not start at the current position of the source on its own, that would skip
     * every increment that was written in the meantime.
     *
     * <p>A <b>shared</b> storage holds the offset of the whole group of replicas: no replica of
     * the group may decide on its own to replay everything (the oldest binlog file of the source)
     * or to skip the window (the current position of the source). The capture fails fast and an
     * operator repairs the storage. The policy of a corrupted offset
     * ({@code cdc.capture.offset-corrupt-policy}) applies to the file storage, the one of a single
     * process.
     *
     * @param store         the storage ({@code null} when the capture has none)
     * @param policy        the policy of a corrupted offset
     * @param sourceConfig  the source configuration (the policy updates it with the position it
     *                      decides)
     * @param earliestOffset reads the oldest binlog file of the source
     * @return the decision
     * @throws IllegalStateException when the storage holds an offset that cannot be used and the
     *         capture does not start
     */
    static OffsetDecision decideFromStorage(
            OffsetStore store,
            CaptureConfig.OffsetCorruptPolicy policy,
            MySqlSourceConfig sourceConfig,
            Supplier<BinlogOffset> earliestOffset) {
        if (store == null) {
            return new OffsetDecision(null, null);
        }
        try {
            return new OffsetDecision(store.load(), null);
        } catch (OffsetStoreCorruptedException e) {
            if (store.shared()) {
                // The offset of the whole group is broken: no replica of the group may decide to
                // replay everything or to skip the window. The capture fails fast.
                throw new IllegalStateException("The offset storage of the group is corrupted ("
                        + e.getMessage() + "): the capture does not start, the increments that were written in the"
                        + " meantime would be lost otherwise. Repair the offset storage (copy the offset of a healthy"
                        + " replica over it) or delete it: the capture then starts at the current position of the"
                        + " source.");
            }
            // The offset of a single process is broken: the policy decides what happens, and the
            // default one refuses to start.
            String description = applyCorruptPolicy(policy, e.getMessage(), sourceConfig, earliestOffset);
            return new OffsetDecision(null, description);
        }
    }

    /**
     * Resolves the start position and starts the term of the leadership.
     *
     * <p>The order matters: the offset is read <b>before</b> the term is started. A storage that
     * holds a broken offset must not be written to before the policy of a corrupted offset has been
     * applied: the term of the ZooKeeper storage writes the payload of the offset, and that would
     * replace the broken payload with an empty one - the capture would read an empty storage
     * afterwards and start at the current position of the source.
     *
     * @param store         the storage
     * @param startPosition resolves the start position (it reads the storage)
     * @return the epoch of the term
     */
    static long startTerm(OffsetStore store, Runnable startPosition) {
        return startTerm(store, startPosition, null, null);
    }

    /**
     * Resolves the start position and starts the term of the leadership, if the leadership is still
     * held when the position is resolved.
     *
     * <p>The resolution of the position takes a while: the storage is read and the source is
     * queried. The leadership can be lost in the middle of it (the session of ZooKeeper expires,
     * the lock of MySQL is taken over). A process that lost it must <b>not</b> take the term of the
     * shared storage: the epoch it would write there is the fencing token of the storage, and the
     * leader that took over in the meantime would be fenced out by it.
     *
     * <p>The check is therefore made between the two steps, and not before the resolution: the
     * leadership can be lost while the position is resolved, and the check has to see that.
     *
     * @param store         the storage
     * @param startPosition resolves the start position (it reads the storage)
     * @param stillLeader   whether the leadership is still held; {@code null} when it is not checked
     *                       (the mode without an election)
     * @return the epoch of the term
     * @throws LeadershipLostException when the leadership was lost before the term started
     */
    static long startTerm(OffsetStore store, Runnable startPosition, BooleanSupplier stillLeader) {
        return startTerm(store, startPosition, stillLeader, null);
    }

    /**
     * Resolves the start position and starts the term of the leadership, if the leadership is still
     * held when the position is resolved.
     *
     * <p>The lock of the election is given to the storage: the storage checks it in the same
     * operation that takes the fencing token of the term, so that a leader that has been replaced
     * cannot take the token of the term (the token is what fences the new leader).
     *
     * @param store         the storage
     * @param startPosition resolves the start position (it reads the storage)
     * @param stillLeader   whether the leadership is still held; {@code null} when it is not checked
     *                       (the mode without an election)
     * @param lock          the lock of the election; {@code null} when the storage does not have to
     *                       check it
     * @return the epoch of the term
     * @throws LeadershipLostException when the leadership was lost before the term started
     * @throws OffsetFencedException  when the lock of the election is not held anymore
     */
    static long startTerm(OffsetStore store, Runnable startPosition, BooleanSupplier stillLeader, LeadershipLock lock) {
        startPosition.run();
        if (stillLeader != null && !stillLeader.getAsBoolean()) {
            throw new LeadershipLostException();
        }
        return store.beginTerm(lock);
    }

    /**
     * Thrown when the leadership is lost while the capture is taking over: the capture must not
     * take the term of the shared storage and must not start the pipeline of a term it does not
     * own any more.
     */
    static class LeadershipLostException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        LeadershipLostException() {
            super("The leadership was lost while the capture was taking over");
        }
    }

    /**
     * Applies the policy of a corrupted offset storage.
     *
     * <p>{@code fail} (the default) refuses to start: the capture stops and says which storage is
     * broken, so that an operator repairs it. {@code earliest} starts at the oldest binlog file of
     * the source (everything is replayed). {@code latest} starts at the current position of the
     * source - the increments of the window are lost, which is why it has to be chosen
     * explicitly.
     *
     * <p>The two policies that go on start the capture from another position: the record that
     * cannot be read is replaced by the first offset that is written.
     *
     * @param policy         the policy
     * @param corruption     the reason the storage could not be read
     * @param sourceConfig   the source configuration (it is updated with the resolved position)
     * @param earliestOffset reads the oldest binlog file of the source
     * @return the description of the position, {@code null} when the normal resolution continues
     *         (the {@code latest} policy)
     * @throws IllegalStateException when the policy is {@code fail} (the capture does not start)
     */
    static String applyCorruptPolicy(
            CaptureConfig.OffsetCorruptPolicy policy,
            String corruption,
            MySqlSourceConfig sourceConfig,
            Supplier<BinlogOffset> earliestOffset) {
        switch (policy) {
            case EARLIEST -> {
                BinlogOffset earliest = earliestOffset.get();
                if (earliest == null) {
                    throw new IllegalStateException("The offset storage is corrupted (" + corruption
                            + ") and the policy 'earliest' cannot read the oldest binlog file of the source:"
                            + " grant the REPLICATION CLIENT privilege to the account of the capture");
                }
                // the file/pos mode: the GTID set would decide the position otherwise
                sourceConfig.setGtidSet(null);
                sourceConfig.setBinlogFilename(earliest.getFile());
                sourceConfig.setBinlogPosition(earliest.getPosition());
                LOG.warning("The offset storage is corrupted (" + corruption + "): the capture starts at the"
                        + " oldest binlog file of the source (" + earliest.getFile() + ":" + earliest.getPosition()
                        + "), everything that was written in the meantime is replayed");
                return earliest.getFile() + ":" + earliest.getPosition()
                        + " (the oldest binlog file of the source: the offset storage is corrupted)";
            }
            case LATEST -> {
                LOG.severe("The offset storage is corrupted (" + corruption + "): the capture starts at the"
                        + " current position of the source, the increments that were written in the meantime"
                        + " are LOST");
                return null;
            }
            default ->
                throw new IllegalStateException("The offset storage is corrupted (" + corruption + ")."
                        + " The capture does not start: starting at the current position of the source would skip"
                        + " the increments that were written in the meantime."
                        + " Repair the offset storage (or copy the offset of a healthy replica over it), or set"
                        + " cdc.capture.offset-corrupt-policy explicitly:"
                        + " 'earliest' starts at the oldest binlog file of the source (everything is replayed,"
                        + " the rows that were delivered are delivered again),"
                        + " 'latest' starts at the current position of the source (the increments of the window"
                        + " are lost)");
        }
    }

    /**
     * Asks the server for the oldest binlog file it still has.
     *
     * <p>The first file of {@code SHOW BINARY LOGS} is the oldest one that was not purged yet. The
     * events of a file start at the position 4 (the first four bytes are the magic number of the
     * file).
     *
     * @param sourceConfig the source configuration
     * @return the oldest offset of the source, or {@code null} when it cannot be obtained
     */
    private BinlogOffset earliestServerOffset(MySqlSourceConfig sourceConfig) {
        try (Connection conn = DriverManager.getConnection(
                        sourceJdbcUrl(sourceConfig), sourceConfig.getUsername(), sourceConfig.getPassword());
                Statement st = conn.createStatement()) {
            try (ResultSet rs = st.executeQuery("SHOW BINARY LOGS")) {
                if (rs.next()) {
                    return new BinlogOffset(rs.getString("Log_name"), 4L);
                }
            }
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Failed to read the oldest binlog file of the source: " + e.getMessage());
        }
        return null;
    }

    /**
     * Decides which offset to start capturing from.
     *
     * <p>Priority:
     * <ol>
     *     <li>GTID explicitly given in the configuration → GTID mode: the position is the set of
     *         the executed GTIDs, the configured set merged with the one of the offset storage;</li>
     *     <li>binlog file name explicitly given in the configuration → use it;</li>
     *     <li>the offset storage contains an offset → resume;</li>
     *     <li>neither is present → {@code null}, the caller asks the server for the current offset
     *         ("start from now").</li>
     * </ol>
     *
     * <p>The GTID mode is the only one that <b>merges</b> the two positions: the configured set is
     * the position of the <i>first</i> start, and the stored set is the position the capture has
     * reached. Without the merge a restart would ask the server for every transaction that is not
     * in the configured set — the whole history since it would be replayed on every restart, and a
     * takeover of the HA mode would ignore the shared offset (and could even move it backwards).
     *
     * <p>The mode itself follows the <b>configuration</b> and not the stored offset: a source that
     * has the GTID mode of MySQL turned on (MySQL 9.x has it on by default) writes a set of
     * transactions into the offset storage even when the capture reads the binlog in the file/pos
     * mode. Switching the mode because of that set would ask the server for the transactions that
     * are not in it — the whole history of the source would be replayed on every restart.
     *
     * @param sourceConfig the source configuration (it is updated with the resolved position)
     * @param saved        the offset of the storage, {@code null} when there is none
     * @return the description of the position for the log, {@code null} when there is no decision
     */
    static String resolveStartPosition(MySqlSourceConfig sourceConfig, BinlogOffset saved) {
        if (sourceConfig.getGtidSet() != null && !sourceConfig.getGtidSet().isBlank()) {
            String configured = sourceConfig.getGtidSet();
            String set = mergeGtidSets(configured, saved);
            sourceConfig.setGtidSet(set);
            if (!set.equals(configured)) {
                // the stored set has moved the position forward
                return "GTID " + set + " (resume)";
            }
            return "GTID " + set;
        }
        if (sourceConfig.getBinlogFilename() != null
                && !sourceConfig.getBinlogFilename().isBlank()) {
            return sourceConfig.getBinlogFilename() + ":" + sourceConfig.getBinlogPosition();
        }
        if (saved != null && saved.isValid()) {
            sourceConfig.setBinlogFilename(saved.getFile());
            sourceConfig.setBinlogPosition(saved.getPosition());
            return saved.getFile() + ":" + saved.getPosition() + " (resume)";
        }
        return null;
    }

    /**
     * Merges the configured GTID set with the one of the offset storage.
     *
     * <p>The result is the <b>union</b>: what one of the two says is done, is done. So nothing
     * that has been published is published twice, and an operator who raises the configured set
     * still skips what is in it.
     *
     * @param configured the configured set
     * @param saved      the offset of the storage, {@code null} when there is none
     * @return the merged set, in the format of MySQL
     */
    static String mergeGtidSets(String configured, BinlogOffset saved) {
        if (saved == null || saved.getGtid() == null || saved.getGtid().isBlank()) {
            return configured;
        }
        GtidSet set = new GtidSet();
        set.add(configured);
        set.add(saved.getGtid());
        String merged = set.toSetString();
        if (merged.isEmpty()) {
            // a set that cannot be parsed must not become an empty set: an empty set would ask
            // the server for everything
            return configured;
        }
        return merged;
    }

    /**
     * Asks the server for the current binlog offset.
     *
     * <p>The statement that tells it was renamed: MySQL 8.4 removed {@code SHOW MASTER STATUS} and
     * calls it {@code SHOW BINARY LOG STATUS} since then. The new name is asked for first, and the
     * old one is the fallback, so that the position is read on every version of MySQL.
     *
     * <p>Without the position the capture does not know where the stream starts: the connector
     * then asks the server for the oldest binlog file it still has, and the whole history of the
     * source is published again - the rows of the window that the offset storage remembers are
     * published a second time.
     *
     * @param sourceConfig the capture configuration
     * @return the current offset, or {@code null} when it cannot be obtained
     */
    private BinlogOffset currentServerOffset(MySqlSourceConfig sourceConfig) {
        try (Connection conn = DriverManager.getConnection(
                        sourceJdbcUrl(sourceConfig), sourceConfig.getUsername(), sourceConfig.getPassword());
                Statement st = conn.createStatement()) {
            return readCurrentOffset(sql -> {
                try (ResultSet rs = st.executeQuery(sql)) {
                    if (!rs.next()) {
                        // the statement answers with no row: the source has no binary log
                        return null;
                    }
                    return new BinlogOffset(rs.getString("File"), rs.getLong("Position"));
                }
            });
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Failed to read the current binlog offset of the source: " + e.getMessage());
            return null;
        }
    }

    /**
     * Reads the current binlog offset of the source.
     *
     * <p>The statements are asked for one after the other: the first one that the source knows
     * gives the position. A source that does not know a statement says so with a syntax error,
     * and the next one is tried - the position of a source that is not asked the right statement
     * is not known, and the capture would start at the oldest binlog file of the source instead.
     *
     * @param reader reads the position with one statement
     * @return the current offset, {@code null} when it cannot be obtained
     */
    static BinlogOffset readCurrentOffset(OffsetReader reader) {
        String failure = "the source did not tell its current binlog offset";
        for (String statement : CURRENT_OFFSET_STATEMENTS) {
            try {
                BinlogOffset offset = reader.read(statement);
                if (offset != null) {
                    return offset;
                }
                // the statement answers with no row: the source has no binary log
                failure = "the source has no binary log";
            } catch (SQLException e) {
                if (!isUnknownStatement(e)) {
                    LOG.log(
                            Level.WARNING,
                            "Failed to read the current binlog offset of the source (" + statement + "): "
                                    + e.getMessage());
                    return null;
                }
                // the source does not know this statement: the next one is the same thing under
                // another name
                failure = "the source does not know '" + statement + "'";
            }
        }
        LOG.log(Level.WARNING, "Failed to read the current binlog offset of the source: " + failure);
        return null;
    }

    /**
     * Reads the current binlog offset of a source with one statement.
     */
    interface OffsetReader {

        /**
         * Reads the position.
         *
         * @param statement the statement to run
         * @return the position, {@code null} when the statement answered with no row
         * @throws SQLException when the statement failed
         */
        BinlogOffset read(String statement) throws SQLException;
    }

    /**
     * Whether the source does not know the statement it was asked for.
     *
     * @param e the error of the statement
     * @return whether the statement does not exist on that server
     */
    private static boolean isUnknownStatement(SQLException e) {
        return e.getErrorCode() == ERROR_SYNTAX;
    }

    /**
     * Pauses delivery (no data is lost, it is just not sent downstream).
     */
    public void pause() {
        CapturePublisher p = this.publisher;
        if (p != null) {
            p.pause();
        }
    }

    /**
     * Resumes delivery.
     */
    public void resume() {
        CapturePublisher p = this.publisher;
        if (p != null) {
            p.resume();
        }
    }

    /**
     * Invalidates the whole table schema cache, so that the next table read reloads the schema
     * from the JDBC metadata.
     */
    public void reloadSchema() {
        MySqlBinlogSource s = this.source;
        if (s != null) {
            s.invalidateSchema();
        }
    }

    /**
     * Looks up the table schema.
     *
     * @param db    database name
     * @param table table name
     * @return the table schema, or {@code null} when the table does not exist
     * @throws SQLException if the metadata query fails
     */
    public TableSchema schema(String db, String table) throws SQLException {
        TableSchemaCache cache = this.schemaCache;
        if (cache == null) {
            return null;
        }
        return cache.get(db, table);
    }

    /**
     * Running status.
     *
     * @return a status snapshot
     */
    public Map<String, Object> status() {
        Map<String, Object> out = new LinkedHashMap<>();
        MySqlBinlogSource s = this.source;
        CapturePublisher p = this.publisher;

        out.put("running", s != null && s.isRunning());
        out.put("connected", s != null && s.isConnected());
        out.put("paused", p != null && p.isPaused());
        // Whether the publisher delivers the changes to the queue: a publisher that stopped (the
        // offset write was refused, the offset storage was reset) never delivers again, and the
        // capture reads the binlog for nothing.
        out.put("publishing", p != null && p.isRunning());
        out.put("startOffset", startOffsetDesc);

        Map<String, Object> binlog = new LinkedHashMap<>();
        if (s != null) {
            binlog.put("file", s.router().binlogFile());
            binlog.put("position", s.router().lastPosition());
            binlog.put("gtid", s.router().currentGtid());
            binlog.put("eventTs", s.router().lastEventTs());
            binlog.put("records", s.router().recordCount());
        }
        out.put("binlog", binlog);

        Map<String, Object> schema = new LinkedHashMap<>();
        if (s != null) {
            schema.put("mismatch", s.router().schemaMismatch());
            schema.put("blocked", s.router().blockedRows());
        }
        TableSchemaCache cache = this.schemaCache;
        schema.put("cached", cache == null ? 0 : cache.size());
        out.put("schema", schema);

        Map<String, Object> mq = new LinkedHashMap<>();
        mq.put("type", config.mq.type);
        mq.put("env", config.mq.env);
        out.put("mq", mq);

        Map<String, Object> queue = new LinkedHashMap<>();
        BlockingQueue<RecordBatch> q = this.queue;
        queue.put("size", q == null ? 0 : q.size());
        queue.put("capacity", config.queueSize);
        queue.put("batches", batches.get());
        queue.put("records", enqueued.get());
        out.put("queue", queue);

        if (p != null) {
            out.put("published", p.publishedCount());
            out.put("publishFailures", p.failureCount());
        }
        // The offset of the last batch this process delivered: it is the position of the stream
        // as this process sees it. A process that delivered nothing (a standby) does not own a
        // position any more, and it says so (the offset is null).
        out.put("lastOffset", p == null ? null : p.lastOffset());
        // The moment of the last delivery: it tells an idle capture from a stuck one.
        out.put("lastDeliveryAt", p == null ? 0L : p.lastDeliveryAt());
        // The offset that is stored in the offset storage: it is the position of the stream as
        // every replica of the job sees it (the leader writes it, the standby reads it).
        Map<String, Object> stored = storedOffsetStatus();
        out.putAll(stored);
        out.put("ha", haStatus(stored));
        out.put("spi", spiStatus());
        return out;
    }

    /**
     * The offset and the term that are stored in the offset storage.
     *
     * <p>The storage is read on every call: it is the only place where the position of the stream
     * and the term of the leader are known. A storage that cannot be read does not break the
     * status: the reason is in the answer.
     *
     * @return the status of the storage
     */
    private Map<String, Object> storedOffsetStatus() {
        Map<String, Object> out = new LinkedHashMap<>();
        OffsetStore store = this.offsetStore;
        if (store == null) {
            out.put("storedOffset", null);
            out.put("storedEpoch", 0L);
            return out;
        }
        try {
            BinlogOffset stored = store.load();
            out.put("storedOffset", describe(stored));
        } catch (Exception e) {
            // The storage holds a record that cannot be used (or it cannot be reached): the
            // status says so instead of pretending that there is no offset.
            out.put("storedOffset", null);
            out.put("storedOffsetError", String.valueOf(e.getMessage()));
        }
        try {
            out.put("storedEpoch", store.currentEpoch());
        } catch (Exception e) {
            out.put("storedEpoch", 0L);
            out.put("storedEpochError", String.valueOf(e.getMessage()));
        }
        return out;
    }

    /**
     * The offset in the short form (the file and the position), the form the log uses.
     *
     * @param offset the offset
     * @return the description of the offset, or {@code null} when there is none
     */
    private static String describe(BinlogOffset offset) {
        return offset == null ? null : offset.getFile() + ":" + offset.getPosition();
    }

    /**
     * The readiness of the capture: whether this process can do the work it has to do.
     *
     * <p>A capture that has not started at all is not ready: it captures nothing.
     *
     * <p>A standby in the HA mode waits for the leader: that is what it is supposed to do, so it
     * is ready. It is not ready when its takeover keeps failing (the source does not answer, the
     * offset storage is broken): it is not waiting for a leader, it is broken.
     *
     * <p>A leader (and a capture that runs without the HA mode) is ready when the source is
     * connected, the capture runs and the publisher delivers. The publisher is the thread that
     * sends the changes to the queue: a publisher that stopped (the offset write was refused,
     * the offset storage was reset) never delivers again, so the capture cannot do its work any
     * more, whatever the state of the source is.
     *
     * @return a snapshot with the key {@code ready} and the key {@code reason}
     */
    public Map<String, Object> readiness() {
        Map<String, Object> out = new LinkedHashMap<>();
        boolean ha = config.ha.haEnabled();
        boolean leader = this.leader;
        boolean started = this.running.get();
        MySqlBinlogSource s = this.source;
        boolean running = s != null && s.isRunning();
        boolean connected = s != null && s.isConnected();
        int failures = takeoverFailures.get();
        String publisherProblem = publisherProblem(this.publisher);
        boolean ready = isReady(ha, leader, started, running, connected, publisherProblem.isEmpty(), failures);
        out.put("ready", ready);
        out.put(
                "reason",
                readinessReason(ha, leader, started, running, connected, publisherProblem, failures, takeoverError));
        out.put("role", ha ? (leader ? "leader" : "standby") : "standalone");
        return out;
    }

    /**
     * Why the publisher of the capture does not deliver, empty when it delivers.
     *
     * <p>The publisher stops for good when the write of the offset is refused (another leader has
     * taken over), when the offset storage has been reset (the capture does not know where it is
     * any more, so it delivers nothing) or when a message will never be delivered (the broker
     * refused the record for good). The capture is not ready then: it reads the binlog and
     * fills the queue, but nothing goes out.
     *
     * @param publisher the publisher of the capture, {@code null} when there is none
     * @return the reason, empty when the publisher delivers
     */
    private static String publisherProblem(CapturePublisher publisher) {
        if (publisher == null) {
            return "the publisher is not started";
        }
        if (publisher.isRunning()) {
            return "";
        }
        String reason = publisher.stopReason();
        if (reason != null && !reason.isEmpty()) {
            return reason;
        }
        // The publisher stopped without saying why (the shutdown of the process)
        return "the publisher does not deliver any more";
    }

    /**
     * Whether the capture is ready.
     *
     * @param haEnabled        whether the HA mode is on
     * @param leader           whether this process holds the leadership
     * @param started          whether the capture has started at all
     * @param running          whether the capture runs
     * @param connected        whether the source is connected
     * @param delivering       whether the publisher delivers the changes to the queue
     * @param takeoverFailures the takeovers that failed in a row
     * @return whether the capture can do the work it has to do
     */
    static boolean isReady(
            boolean haEnabled,
            boolean leader,
            boolean started,
            boolean running,
            boolean connected,
            boolean delivering,
            int takeoverFailures) {
        if (!started) {
            // The capture does not even run: it cannot be ready, whatever its role is.
            return false;
        }
        if (haEnabled && !leader) {
            // A standby waits for the leader: it is ready as long as its takeover does not keep
            // failing. It has no publisher: it does not capture, it waits.
            return takeoverFailures < READY_TAKEOVER_FAILURES;
        }
        if (!delivering) {
            // The publisher does not deliver any more: the capture reads the binlog and fills the
            // queue, but nothing goes out. It cannot do its work.
            return false;
        }
        return running && connected;
    }

    /**
     * Why the capture is ready, or why it is not.
     *
     * @param haEnabled        whether the HA mode is on
     * @param leader           whether this process holds the leadership
     * @param started          whether the capture has started at all
     * @param running          whether the capture runs
     * @param connected        whether the source is connected
     * @param publisherProblem why the publisher does not deliver, empty when it delivers
     * @param takeoverFailures the takeovers that failed in a row
     * @param takeoverError    the reason of the last takeover that failed
     * @return the reason
     */
    static String readinessReason(
            boolean haEnabled,
            boolean leader,
            boolean started,
            boolean running,
            boolean connected,
            String publisherProblem,
            int takeoverFailures,
            String takeoverError) {
        if (!started) {
            return "the capture does not run";
        }
        if (haEnabled && !leader) {
            if (takeoverFailures < READY_TAKEOVER_FAILURES) {
                return "the capture is in standby, it waits for the leader";
            }
            return "the takeover of the capture keeps failing: " + takeoverError;
        }
        if (publisherProblem != null && !publisherProblem.isEmpty()) {
            return publisherProblem;
        }
        if (!running) {
            return "the capture does not run";
        }
        if (!connected) {
            return "the source is not connected";
        }
        return "the capture is running";
    }

    /**
     * The implementations of the extension points that are on the classpath.
     *
     * @return the types
     */
    private Map<String, Object> spiStatus() {
        Map<String, Object> spi = new LinkedHashMap<>();
        spi.put("offsetStores", OffsetStoreFactory.types());
        spi.put("leaderElectors", LeaderElectorFactory.types());
        spi.put("messageQueues", MqFactory.types());
        return spi;
    }

    /**
     * The HA state of this process.
     *
     * @param stored the state of the offset storage (the token that is stored is part of it)
     * @return the state
     */
    private Map<String, Object> haStatus(Map<String, Object> stored) {
        Map<String, Object> ha = new LinkedHashMap<>();
        boolean enabled = config.ha.haEnabled();
        ha.put("enabled", enabled);
        // without the election there is no role: the process is the only one that captures
        ha.put("role", !enabled ? "standalone" : (this.leader ? "leader" : "standby"));
        // What the process is doing: the role alone does not tell a standby that waits for the
        // leader from a standby whose takeover keeps failing.
        ha.put("phase", currentPhase().label());
        ha.put("streamId", sourceId);
        ha.put("lockName", this.lockName);
        ha.put("elector", enabled ? config.ha.effectiveElector() : "none");
        // true when the mode was derived from the configured election instead of being forced
        ha.put("auto", config.ha.enabled == null);
        OffsetStore store = this.offsetStore;
        ha.put("offsetStore", store == null ? "none" : store.type());
        // The token of this process: a standby has none (it has not taken a term).
        ha.put("epoch", store == null ? 0L : store.epoch());
        // The token that is stored: it is the term of the leader, and it tells a storage that
        // holds a term from a storage that was emptied behind the back of the capture.
        ha.put("storedEpoch", stored.get("storedEpoch"));
        // The moment the role changed, the moment of the last election attempt, how many there
        // were, and the reason of the last failure of the election.
        ha.put("roleSince", roleSince);
        ha.put("lastElectionAt", lastElectionAt);
        ha.put("lastElectionError", lastElectionError);
        ha.put("electionAttempts", electionAttempts.get());
        // the takeovers that failed in a row: they are the reason why a standby is not ready
        ha.put("takeoverFailures", takeoverFailures.get());
        ha.put("takeoverError", takeoverError);
        // whether the backend of the election tells the changes of the lock: when it does, the
        // capture checks the lock as soon as it is told that it changed, and it does not wait for
        // the next poll
        ha.put("notifiesChanges", electionNotifies);
        // the state of the connection to the backend of the election: it says whether the
        // leadership can still be held (the backends whose lock is released by the failure of the
        // connection lose it with the connection, the others keep it until their session expires)
        ha.put("connectionState", connectionState().name().toLowerCase());
        return ha;
    }

    /**
     * The phase of the capture right now.
     *
     * @return the phase
     */
    private CapturePhase currentPhase() {
        CapturePublisher p = this.publisher;
        if (p != null && p.isFenced()) {
            // The write of the offset was refused: another leader has taken over. The election
            // loop has not noticed it yet.
            return CapturePhase.FENCED;
        }
        return this.phase;
    }

    /**
     * @return the configuration
     */
    public CaptureConfig config() {
        return config;
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
