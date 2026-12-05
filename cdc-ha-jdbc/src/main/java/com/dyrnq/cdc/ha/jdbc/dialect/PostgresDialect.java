package com.dyrnq.cdc.ha.jdbc.dialect;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The dialect of PostgreSQL.
 *
 * <p>The lock is an <b>advisory lock</b>: {@code pg_try_advisory_lock(key)} takes it without
 * waiting, {@code pg_advisory_unlock(key)} gives it back. It is scoped to the session: it
 * disappears when the connection is closed or broken, so a crashed leader releases it without any
 * cleanup — the same semantics as the named lock of MySQL.
 *
 * <p>The advisory locks of PostgreSQL are keyed by a 64 bit integer, so the name of the lock is
 * hashed into one (see {@link JdbcDialects#lockKey(String)}). The two key spaces of PostgreSQL
 * (the {@code bigint} one and the pair of {@code int4}s) do not overlap.
 *
 * <p>Whether the lock is still held is read from {@code pg_locks}: a bigint advisory lock is stored
 * with the high 32 bits of the key in {@code classid}, the low 32 bits in {@code objid} and
 * {@code objsubid = 1}. The row of the current session ({@code pg_backend_pid()}) is the one that
 * counts.
 */
public class PostgresDialect implements JdbcDialect {

    private static final Logger LOG = Logger.getLogger(PostgresDialect.class.getName());

    @Override
    public String name() {
        return "postgres";
    }

    @Override
    public String quote(String identifier) {
        return "\"" + identifier + "\"";
    }

    @Override
    public String qualifiedName(String schema, String table) {
        if (schema == null || schema.isBlank()) {
            return quote(table);
        }
        return quote(schema) + "." + quote(table);
    }

    @Override
    public String createSchemaSql(String schema) {
        return "CREATE SCHEMA IF NOT EXISTS " + quote(schema);
    }

    @Override
    public String createTableSql(String qualifiedTable) {
        return "CREATE TABLE IF NOT EXISTS " + qualifiedTable + " ("
                + "\"source_id\" VARCHAR(191) NOT NULL,"
                + "\"binlog_file\" VARCHAR(255) NOT NULL DEFAULT '',"
                + "\"binlog_position\" BIGINT NOT NULL DEFAULT 0,"
                + "\"gtid\" VARCHAR(4096) NOT NULL DEFAULT '',"
                + "\"event_ts\" BIGINT NOT NULL DEFAULT 0,"
                + "\"epoch\" BIGINT NOT NULL DEFAULT 0,"
                + "\"updated_at\" BIGINT NOT NULL DEFAULT 0,"
                + "PRIMARY KEY (\"source_id\")"
                + ")";
    }

    @Override
    public String createTermTableSql(String qualifiedTable) {
        return "CREATE TABLE IF NOT EXISTS " + qualifiedTable + " ("
                + "\"source_id\" VARCHAR(191) NOT NULL,"
                + "\"epoch\" BIGINT NOT NULL DEFAULT 0,"
                + "\"updated_at\" BIGINT NOT NULL DEFAULT 0,"
                + "PRIMARY KEY (\"source_id\")"
                + ")";
    }

    @Override
    public String insertIfAbsentSql(String qualifiedTable) {
        return "INSERT INTO " + qualifiedTable
                + " (source_id, binlog_file, binlog_position, gtid, event_ts, epoch, updated_at)"
                + " VALUES (?, '', 0, '', 0, 0, 0) ON CONFLICT (source_id) DO NOTHING";
    }

    @Override
    public String insertTermIfAbsentSql(String qualifiedTable) {
        return "INSERT INTO " + qualifiedTable
                + " (source_id, epoch, updated_at) VALUES (?, ?, 0) ON CONFLICT (source_id) DO NOTHING";
    }

    @Override
    public boolean tryAcquire(Connection connection, String lockName) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            ps.setLong(1, JdbcDialects.lockKey(lockName));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    @Override
    public boolean verify(Connection connection, String lockName) throws SQLException {
        long key = JdbcDialects.lockKey(lockName);
        // the key is stored in two 32 bit halves; they are unsigned, hence the shifts
        long classid = (key >>> 32) & 0xFFFFFFFFL;
        long objid = key & 0xFFFFFFFFL;
        try (PreparedStatement ps = connection.prepareStatement("SELECT count(*) FROM pg_locks"
                + " WHERE locktype = 'advisory' AND granted AND objsubid = 1"
                + " AND classid::bigint = ? AND objid::bigint = ?"
                + " AND pid = pg_backend_pid()")) {
            ps.setLong(1, classid);
            ps.setLong(2, objid);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                boolean held = rs.getLong(1) > 0;
                if (!held) {
                    LOG.warning("The advisory lock " + lockName + " is not held by this session anymore,"
                            + " the leadership is lost");
                }
                return held;
            }
        }
    }

    @Override
    public void releaseLock(Connection connection, String lockName) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT pg_advisory_unlock(?)")) {
            ps.setLong(1, JdbcDialects.lockKey(lockName));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
            }
        } catch (SQLException e) {
            LOG.log(Level.FINE, "Failed to release the advisory lock " + lockName, e);
        }
    }

    @Override
    public String sessionId(Connection connection) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT pg_backend_pid()");
                ResultSet rs = ps.executeQuery()) {
            return rs.next() ? String.valueOf(rs.getLong(1)) : "";
        }
    }

    @Override
    public boolean lockHeldBy(Connection connection, String lockName, String sessionId) throws SQLException {
        if (sessionId == null || sessionId.isEmpty()) {
            return false;
        }
        long pid;
        try {
            pid = Long.parseLong(sessionId);
        } catch (NumberFormatException e) {
            return false;
        }
        long key = JdbcDialects.lockKey(lockName);
        // the key is stored in two 32 bit halves; they are unsigned, hence the shifts
        long classid = (key >>> 32) & 0xFFFFFFFFL;
        long objid = key & 0xFFFFFFFFL;
        try (PreparedStatement ps = connection.prepareStatement("SELECT count(*) FROM pg_locks"
                + " WHERE locktype = 'advisory' AND granted AND objsubid = 1"
                + " AND classid::bigint = ? AND objid::bigint = ? AND pid = ?")) {
            ps.setLong(1, classid);
            ps.setLong(2, objid);
            ps.setLong(3, pid);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>The timeout of an idle session is a setting of PostgreSQL 14 and of the versions after it.
     * An older database does not know it: the statement fails, and the election says so - the
     * session of a frozen leader is then released when the database gives up on it, which takes
     * longer.
     */
    @Override
    public String sessionTimeoutSql(long timeoutMs) {
        if (timeoutMs <= 0L) {
            return null;
        }
        return "SET SESSION idle_session_timeout = '" + timeoutMs + "ms'";
    }
}
