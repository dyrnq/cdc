package com.dyrnq.cdc.ha.jdbc.dialect;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * The dialect of a JDBC database: everything the shared offset storage and the leader election need
 * that is <b>not</b> standard SQL.
 *
 * <p>Most of the SQL of the two implementations is portable ({@code SELECT ... WHERE source_id = ?},
 * {@code UPDATE ... WHERE source_id = ? AND epoch = ?}). What is not portable is:
 *
 * <ul>
 *     <li>the DDL — MySQL has {@code CREATE DATABASE} and {@code ENGINE=InnoDB}, PostgreSQL has
 *         {@code CREATE SCHEMA} and no engine;
 *     <li>the "insert the row when it does not exist yet" — MySQL has {@code INSERT IGNORE},
 *         PostgreSQL has {@code ON CONFLICT DO NOTHING};
 *     <li>the <b>advisory lock</b> — the mechanism of the leader election. MySQL has
 *         {@code GET_LOCK}, PostgreSQL has {@code pg_try_advisory_lock}. Both are scoped to the
 *         session (the lock dies with the connection), which is exactly the lease semantics a
 *         failover needs.
 * </ul>
 *
 * <p>The dialect is not chosen in the configuration: it is detected from the database itself (see
 * {@link JdbcDialects}), so the same configuration works with every database and a new one only
 * needs a new dialect.
 */
public interface JdbcDialect {

    /**
     * @return the name of the database, e.g. {@code mysql}
     */
    String name();

    /**
     * Quotes an identifier (a schema or a table name).
     *
     * @param identifier the identifier; it has been validated before it gets here
     * @return the quoted identifier
     */
    String quote(String identifier);

    /**
     * Builds the fully qualified name of the offset table.
     *
     * @param schema the schema, may be empty (the table is then in the default schema of the
     *                connection)
     * @param table  the name of the table
     * @return the qualified name, quoted
     */
    String qualifiedName(String schema, String table);

    /**
     * The statement that creates the schema when it does not exist yet.
     *
     * @param schema the name of the schema
     * @return the statement
     */
    String createSchemaSql(String schema);

    /**
     * The statement that creates the offset table when it does not exist yet.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @return the statement
     */
    String createTableSql(String qualifiedTable);

    /**
     * The statement that creates the table of the terms when it does not exist yet.
     *
     * <p>The table of the terms holds the fencing token of the leadership. It is a table of its
     * own, so that the token does not travel with the backup of the offset.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @return the statement
     */
    String createTermTableSql(String qualifiedTable);

    /**
     * The statement that inserts the empty row of a source when it does not exist yet.
     *
     * <p>The single parameter of the statement is the identity of the source; the other columns
     * are their defaults.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @return the statement
     */
    String insertIfAbsentSql(String qualifiedTable);

    /**
     * The statement that inserts the row of the term of a source when it does not exist yet.
     *
     * <p>The parameters of the statement are the identity of the source and the epoch the term
     * starts from (the epoch of the offset, so that the token does not go back after an upgrade).
     *
     * @param qualifiedTable the fully qualified name of the table
     * @return the statement
     */
    String insertTermIfAbsentSql(String qualifiedTable);

    /**
     * Tries to take the lock, without waiting.
     *
     * @param connection the connection the lock is taken on; it has to stay open for the whole
     *                   leadership term
     * @param lockName   the name of the lock
     * @return {@code true} when this session holds the lock now
     * @throws SQLException when the database cannot be reached
     */
    boolean tryAcquire(Connection connection, String lockName) throws SQLException;

    /**
     * Checks that the lock is still held by <b>this</b> session.
     *
     * @param connection the connection the lock was taken on
     * @param lockName   the name of the lock
     * @return {@code true} when this session still holds the lock
     * @throws SQLException when the database cannot be reached
     */
    boolean verify(Connection connection, String lockName) throws SQLException;

    /**
     * Gives the lock back, so that a standby can take it over immediately.
     *
     * @param connection the connection the lock was taken on
     * @param lockName   the name of the lock
     * @throws SQLException when the database cannot be reached
     */
    void releaseLock(Connection connection, String lockName) throws SQLException;

    /**
     * The id of the session of a connection.
     *
     * <p>The lock of the election is scoped to the session, so the id of the session identifies the
     * holder of the lock: the storage of the offset reads it and can check that the lock is still
     * held by the same session.
     *
     * @param connection the connection
     * @return the id of the session, as a string (the number it is in every database)
     * @throws SQLException when the database cannot be reached
     */
    String sessionId(Connection connection) throws SQLException;

    /**
     * Checks that the lock is still held by the session with that id.
     *
     * <p>The check is made from another session, so it tells that the lock of the election is still
     * held by the process that took it. When the session of the holder dies, the lock is released
     * by the database, and the check fails.
     *
     * @param connection the connection the check is made from
     * @param lockName   the name of the lock
     * @param sessionId  the id of the session that took the lock
     * @return whether the lock is still held by that session
     * @throws SQLException when the database cannot be reached
     */
    boolean lockHeldBy(Connection connection, String lockName, String sessionId) throws SQLException;

    /**
     * The statement that asks the database to close the session when it is not used any more.
     *
     * <p>The lock of the election is scoped to the session: it is released when the session ends.
     * That covers the leader that dies, but not the leader that is <b>frozen</b> (a process that
     * is suspended, a long garbage collection, a machine that hangs): its session is alive, and the
     * lock is never released. The database closes the session of a client that does not talk to it
     * any more, and the lock is gone with it.
     *
     * <p>The statement is applied to the connection of the lock only: the connections of the
     * capture (the source, the offset) have their own life.
     *
     * @param timeoutMs how long the session may stay idle
     * @return the statement, or {@code null} when the database does not know such a setting
     */
    default String sessionTimeoutSql(long timeoutMs) {
        return null;
    }
}
