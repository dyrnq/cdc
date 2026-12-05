package com.dyrnq.cdc.ha.jdbc.election;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.ha.jdbc.dialect.JdbcDialect;
import com.dyrnq.cdc.ha.jdbc.dialect.JdbcDialects;
import com.dyrnq.cdc.spi.JdbcUrls;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeadershipLock;

/**
 * Leader election of the capture side, based on the advisory lock of a JDBC database.
 *
 * <p>Why a database: the capture already depends on the source MySQL, so no extra infrastructure
 * (etcd / ZooKeeper) is needed for the deployments that coordinate through it. The lock is scoped
 * to the <b>session</b>: it is released automatically when the connection is closed or broken —
 * exactly the lease semantics a failover needs (a crashed leader releases the lock without any
 * cleanup).
 *
 * <p>Which lock that is depends on the database, and the database is detected from the JDBC URL
 * (see {@link JdbcDialects}): MySQL has its named lock ({@code GET_LOCK}), PostgreSQL has its
 * advisory lock ({@code pg_try_advisory_lock}).
 *
 * <p>The flow:
 * <ol>
 *     <li>a standby calls {@link #tryAcquire()} every few seconds — it succeeds only when the lock
 *         is free;</li>
 *     <li>the leader calls {@link #verify()} periodically: it checks that the lock is still held
 *         <b>by this very session</b>. A broken connection means the lock is gone → the leadership
 *         is considered lost;</li>
 *     <li>on a shutdown {@link #release()} gives the lock back, so the standby takes over at once.</li>
 * </ol>
 *
 * <p><b>The lease of the lock</b>: the session of the lock is alive as long as the leader talks to
 * the database. A leader that is frozen (a suspended process, a long garbage collection, a hanging
 * machine) does not talk to it any more, but its session stays alive — and the lock with it: the
 * standby would wait for ever. The database closes the session of a client that does not talk to it
 * (the timeout of an idle session), and the lock is released with it: the failover of a frozen
 * leader takes the timeout of the session and the interval between two attempts of the standby.
 *
 * <p>The lock is held on a <b>dedicated connection</b>: the binlog stream and the lock must not
 * share a connection, and the lock connection must stay open for the whole leadership term.
 */
public class JdbcLeaderElector implements LeaderElector {

    private static final Logger LOG = Logger.getLogger(JdbcLeaderElector.class.getName());

    /**
     * The lease of the leadership: how long the session of the lock may stay idle before the
     * database closes it (and releases the lock with it).
     */
    public static final long DEFAULT_LEASE_MS = 10_000L;

    private final String jdbcUrl;

    private final String username;

    private final String password;

    private final String lockName;

    /**
     * The lease of the leadership (milliseconds): the timeout of the idle session of the lock.
     */
    private final long leaseMs;

    /**
     * The id of the session that holds the lock. The lock of a JDBC database is scoped to the
     * session, so the id of the session identifies the holder of the lock: the storage of the
     * offset reads it and checks that the lock is still held by the same session.
     */
    private volatile String sessionId = "";

    private volatile Connection connection;

    private volatile JdbcDialect dialect;

    private volatile boolean leader;

    public JdbcLeaderElector(String jdbcUrl, String username, String password, String lockName) {
        this(jdbcUrl, username, password, lockName, DEFAULT_LEASE_MS);
    }

    /**
     * @param jdbcUrl  the JDBC URL of the database that holds the lock
     * @param username the account
     * @param password the password of the account
     * @param lockName the name of the lock
     * @param leaseMs  the lease of the leadership: the timeout of the idle session of the lock
     */
    public JdbcLeaderElector(String jdbcUrl, String username, String password, String lockName, long leaseMs) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.lockName = lockName;
        this.leaseMs = leaseMs;
    }

    /**
     * Tries to take the lock, without waiting.
     *
     * @return {@code true} when this process holds the lock now
     */
    @Override
    public synchronized boolean tryAcquire() {
        try {
            Connection c = open();
            boolean acquired = dialect().tryAcquire(c, lockName);
            this.leader = acquired;
            if (acquired) {
                this.sessionId = dialect().sessionId(c);
                // The lock is taken: the capture takes over (it reads the offset of the storage
                // and it connects to the source). The leadership is acquired when the term of
                // the storage is taken, and the capture says so then.
                LOG.info("The lock of the election was taken: " + lockName + ", the capture takes over");
            } else {
                this.sessionId = "";
            }
            return acquired;
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Failed to acquire the lock " + lockName + ": " + e.getMessage());
            closeQuietly();
            this.leader = false;
            this.sessionId = "";
            return false;
        }
    }

    /**
     * Checks that the lock is still held by this session.
     *
     * <p>A broken connection means the lock is gone (the database released it) → the leadership is
     * lost.
     *
     * @return {@code true} when this process still holds the lock
     */
    @Override
    public synchronized boolean verify() {
        if (!this.leader) {
            return false;
        }
        try {
            Connection c = open();
            boolean held = dialect().verify(c, lockName);
            if (!held) {
                this.leader = false;
                this.sessionId = "";
                return false;
            }
            return true;
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Failed to verify the lock " + lockName + ": " + e.getMessage());
            closeQuietly();
            this.leader = false;
            this.sessionId = "";
            return false;
        }
    }

    /**
     * Gives the lock back (the standby can take over immediately).
     */
    @Override
    public synchronized void release() {
        if (this.leader) {
            try {
                Connection c = open();
                dialect().releaseLock(c, lockName);
                LOG.info("Released the lock " + lockName);
            } catch (SQLException e) {
                LOG.log(Level.FINE, "Failed to release the lock " + lockName, e);
            }
        }
        this.leader = false;
        this.sessionId = "";
    }

    /**
     * @return whether this process currently holds the lock
     */
    @Override
    public boolean isLeader() {
        return this.leader;
    }

    /**
     * @return the type of the election
     */
    @Override
    public String type() {
        return "jdbc";
    }

    /**
     * @return the name of the lock
     */
    public String lockName() {
        return lockName;
    }

    /**
     * The lease of the leadership: the timeout of the idle session of the lock.
     *
     * <p>The session of the lock is closed by the database when the leader does not renew it, and
     * the lock is released with it. That is what bounds the failover of a frozen leader.
     *
     * @return the lease of the leadership (ms)
     */
    @Override
    public long leaseMs() {
        return this.leaseMs;
    }

    /**
     * The lock of this election: the named lock of MySQL (or the advisory lock of PostgreSQL) is
     * scoped to the session that took it, so the lock is identified by the name of the lock and by
     * the id of that session. The storage of the offset checks it in the same transaction that
     * takes the fencing token of a term.
     *
     * <p>The lock is described even when this process does not hold it (the id of the session is
     * then empty): a process that does not hold the lock may not take a term, and the storage can
     * only tell that from the description.
     *
     * @return the lock of this election
     */
    @Override
    public LeadershipLock lock() {
        String session = this.sessionId;
        return new LeadershipLock("jdbc", jdbcUrl, lockName, session == null ? "" : session);
    }

    @Override
    public void close() {
        release();
        closeQuietly();
    }

    /**
     * Opens the lock connection (reconnecting when the previous one is gone).
     *
     * @return the connection
     * @throws SQLException when the connection cannot be established
     */
    private Connection open() throws SQLException {
        Connection c = this.connection;
        if (c != null && !c.isClosed()) {
            return c;
        }
        c = DriverManager.getConnection(JdbcUrls.withTimeouts(jdbcUrl), username, password);
        c.setAutoCommit(true);
        // The connection is published before the dialect is asked for it: the detection of the
        // dialect uses the connection that was just opened.
        this.connection = c;
        JdbcDialect d = dialect();
        applySessionTimeout(c, d);
        return c;
    }

    /**
     * Asks the database to close the session of the lock when it is not used any more.
     *
     * <p>The lock is scoped to the session: a leader that is frozen (a suspended process, a long
     * garbage collection, a hanging machine) does not talk to the database any more, and the
     * session of a client that stays silent is closed by the database. The lock is released with
     * the session, and the standby takes over: the failover of a frozen leader is bounded by the
     * timeout of the session.
     *
     * <p>The leader renews the session every time it verifies its leadership (the heartbeat of the
     * capture does it on a thread of its own), so the session of a healthy leader never times out.
     *
     * @param c the connection of the lock
     * @param d the dialect of the database
     */
    private void applySessionTimeout(Connection c, JdbcDialect d) {
        if (this.leaseMs <= 0L) {
            return;
        }
        String sql = d.sessionTimeoutSql(this.leaseMs);
        if (sql == null) {
            LOG.warning("The database does not know a timeout of the idle session: the leadership of a frozen"
                    + " process is only released when the session of the database dies");
            return;
        }
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            // An older database does not know the setting (the timeout of an idle session is a
            // setting of PostgreSQL 14 and of the versions after it). The election goes on, and the
            // failover of a frozen leader takes longer.
            LOG.warning("The database did not accept the timeout of the idle session (" + sql + "): the"
                    + " leadership of a frozen process is only released when the session of the database dies: "
                    + e.getMessage());
        }
    }

    /**
     * The dialect of the database behind the connection: it is detected once and then kept.
     *
     * @return the dialect
     * @throws SQLException when the connection cannot be reached
     */
    private JdbcDialect dialect() throws SQLException {
        JdbcDialect d = this.dialect;
        if (d != null) {
            return d;
        }
        Connection c = open();
        d = JdbcDialects.detect(c, jdbcUrl);
        this.dialect = d;
        LOG.info("The lock " + lockName + " lives in a " + d.name() + " database (" + jdbcUrl + ")");
        return d;
    }

    private void closeQuietly() {
        Connection c = this.connection;
        this.connection = null;
        if (c != null) {
            try {
                c.close();
            } catch (SQLException e) {
                LOG.log(Level.FINE, "Failed to close the lock connection", e);
            }
        }
    }
}
