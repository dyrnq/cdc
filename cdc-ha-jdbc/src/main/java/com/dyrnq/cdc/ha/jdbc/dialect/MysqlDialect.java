package com.dyrnq.cdc.ha.jdbc.dialect;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The dialect of MySQL (and of MariaDB, which has the same functions).
 *
 * <p>The lock is the named lock of MySQL: {@code GET_LOCK(name, 0)} takes it without waiting,
 * {@code IS_USED_LOCK(name)} tells which connection holds it and {@code RELEASE_LOCK(name)} gives
 * it back. It is scoped to the connection: it disappears when the connection is closed or broken,
 * so a crashed leader releases it without any cleanup.
 */
public class MysqlDialect implements JdbcDialect {

    private static final Logger LOG = Logger.getLogger(MysqlDialect.class.getName());

    @Override
    public String name() {
        return "mysql";
    }

    @Override
    public String quote(String identifier) {
        return "`" + identifier + "`";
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
        return "CREATE DATABASE IF NOT EXISTS " + quote(schema);
    }

    @Override
    public String createTableSql(String qualifiedTable) {
        return "CREATE TABLE IF NOT EXISTS " + qualifiedTable + " ("
                + "`source_id` VARCHAR(191) NOT NULL,"
                + "`binlog_file` VARCHAR(255) NOT NULL DEFAULT '',"
                + "`binlog_position` BIGINT NOT NULL DEFAULT 0,"
                + "`gtid` VARCHAR(4096) NOT NULL DEFAULT '',"
                + "`event_ts` BIGINT NOT NULL DEFAULT 0,"
                + "`epoch` BIGINT NOT NULL DEFAULT 0,"
                + "`updated_at` BIGINT NOT NULL DEFAULT 0,"
                + "PRIMARY KEY (`source_id`)"
                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
    }

    @Override
    public String createTermTableSql(String qualifiedTable) {
        return "CREATE TABLE IF NOT EXISTS " + qualifiedTable + " ("
                + "`source_id` VARCHAR(191) NOT NULL,"
                + "`epoch` BIGINT NOT NULL DEFAULT 0,"
                + "`updated_at` BIGINT NOT NULL DEFAULT 0,"
                + "PRIMARY KEY (`source_id`)"
                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
    }

    @Override
    public String insertIfAbsentSql(String qualifiedTable) {
        return "INSERT IGNORE INTO " + qualifiedTable
                + " (source_id, binlog_file, binlog_position, gtid, event_ts, epoch, updated_at)"
                + " VALUES (?, '', 0, '', 0, 0, 0)";
    }

    @Override
    public String insertTermIfAbsentSql(String qualifiedTable) {
        return "INSERT IGNORE INTO " + qualifiedTable + " (source_id, epoch, updated_at) VALUES (?, ?, 0)";
    }

    @Override
    public boolean tryAcquire(Connection connection, String lockName) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT GET_LOCK(?, 0)")) {
            ps.setString(1, lockName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                int result = rs.getInt(1);
                return result == 1 && !rs.wasNull();
            }
        }
    }

    @Override
    public boolean verify(Connection connection, String lockName) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT IS_USED_LOCK(?), CONNECTION_ID()")) {
            ps.setString(1, lockName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                long holder = rs.getLong(1);
                boolean held = !rs.wasNull();
                long me = rs.getLong(2);
                if (!held || holder != me) {
                    LOG.warning("The lock " + lockName + " is held by another connection (" + holder
                            + "), the leadership is lost");
                    return false;
                }
                return true;
            }
        }
    }

    @Override
    public void releaseLock(Connection connection, String lockName) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT RELEASE_LOCK(?)")) {
            ps.setString(1, lockName);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
            }
        } catch (SQLException e) {
            LOG.log(Level.FINE, "Failed to release the lock " + lockName, e);
        }
    }

    @Override
    public String sessionId(Connection connection) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT CONNECTION_ID()");
                ResultSet rs = ps.executeQuery()) {
            return rs.next() ? String.valueOf(rs.getLong(1)) : "";
        }
    }

    @Override
    public boolean lockHeldBy(Connection connection, String lockName, String sessionId) throws SQLException {
        if (sessionId == null || sessionId.isEmpty()) {
            return false;
        }
        try (PreparedStatement ps = connection.prepareStatement("SELECT IS_USED_LOCK(?)")) {
            ps.setString(1, lockName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                long holder = rs.getLong(1);
                return !rs.wasNull() && String.valueOf(holder).equals(sessionId);
            }
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>The timeout of MySQL is a number of seconds: the smallest one that is longer than the
     * timeout is used, so that the session of a frozen leader is never cut too early.
     */
    @Override
    public String sessionTimeoutSql(long timeoutMs) {
        long seconds = (timeoutMs + 999L) / 1000L;
        if (seconds < 1L) {
            seconds = 1L;
        }
        return "SET SESSION wait_timeout = " + seconds;
    }
}
