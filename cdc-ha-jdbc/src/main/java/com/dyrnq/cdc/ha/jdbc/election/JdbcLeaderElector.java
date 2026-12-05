package com.dyrnq.cdc.ha.jdbc.election;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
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
 * <p>The lock is held on a <b>dedicated connection</b>: the binlog stream and the lock must not
 * share a connection, and the lock connection must stay open for the whole leadership term.
 */
public class JdbcLeaderElector implements LeaderElector {

    private static final Logger LOG = Logger.getLogger(JdbcLeaderElector.class.getName());

    private final String jdbcUrl;

    private final String username;

    private final String password;

    private final String lockName;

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
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.lockName = lockName;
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
                LOG.info("Acquired the lock " + lockName);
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
        this.connection = c;
        return c;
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
