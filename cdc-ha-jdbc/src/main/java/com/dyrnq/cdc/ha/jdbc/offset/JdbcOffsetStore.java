package com.dyrnq.cdc.ha.jdbc.offset;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.ha.jdbc.dialect.JdbcDialect;
import com.dyrnq.cdc.ha.jdbc.dialect.JdbcDialects;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.JdbcUrls;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;

/**
 * Shared offset storage: one row per source in a table of a JDBC database.
 *
 * <p>Table layout:
 * <pre>{@code
 * CREATE TABLE cdc.cdc_offset (
 *   source_id       VARCHAR(191) NOT NULL,   -- the identity of the stream, e.g. "10.0.0.9:3306"
 *   binlog_file     VARCHAR(255) NOT NULL,
 *   binlog_position BIGINT       NOT NULL,
 *   gtid            VARCHAR(4096) NOT NULL DEFAULT '',
 *   event_ts        BIGINT       NOT NULL DEFAULT 0,
 *   epoch           BIGINT       NOT NULL DEFAULT 0,   -- the term that wrote this offset
 *   updated_at      BIGINT       NOT NULL DEFAULT 0,
 *   PRIMARY KEY (source_id)
 * );
 * }</pre>
 *
 * <p>The database is not named in the configuration of the capture: it is the database of the JDBC
 * URL, and the dialect (MySQL, PostgreSQL, ...) is detected from it (see
 * {@link JdbcDialects}). The URL defaults to the source MySQL, so the offset of a deployment that
 * says nothing lives next to the data it captures.
 *
 * <p><b>Why it has to be shared</b>: when a replica takes over the stream, it has to continue
 * exactly where the previous leader stopped. A local file would leave the standby with its own
 * (stale or missing) offset: it would either replay a part of the stream or skip a part of it.
 *
 * <p><b>Fencing</b>: every leadership term gets its own {@code epoch}, which is bumped when the
 * term starts. The offset is written with {@code WHERE epoch = ?}: a leader that has been replaced
 * can no longer overwrite the offset of the new leader — the write is rejected with an
 * {@link OffsetFencedException}.
 *
 * <p><b>The token lives in a record of its own</b>: the epoch is not the epoch column of the offset
 * row, it is the epoch of a row of the table of the terms:
 *
 * <pre>{@code
 * CREATE TABLE cdc.cdc_offset_term (
 *   source_id  VARCHAR(191) NOT NULL,
 *   epoch      BIGINT       NOT NULL DEFAULT 0,   -- the fencing token
 *   updated_at BIGINT       NOT NULL DEFAULT 0,
 *   PRIMARY KEY (source_id)
 * );
 * }</pre>
 *
 * <p>The token has to outlive the backup and the restore of the offset: an operator who restores
 * the table of the offset from a backup would restore the epoch of the offset as well, and the
 * leader that was fenced out would write again (the row would match its epoch) while the real
 * leader would be fenced out in return. With the token in a record of its own, the restore of the
 * offset does not move the token: the fenced out leader stays fenced out.
 *
 * <p>The record of the term is also what tells <b>a reset</b> and <b>a first start</b> apart: the
 * record of the term is there and the record of the offset is not, then the storage has been
 * emptied (or restored) behind the back of the capture. The capture does not know where it is
 * any more, so it does not write an offset and says what has to be repaired (see
 * {@link OffsetStoreResetException}).
 *
 * <p>The table lives in its own schema (the metadata of the capture job does not belong into the
 * schema of the captured data). The connection itself has no default database, so the table is
 * always addressed with its fully qualified name.
 *
 * <p><b>A row that cannot be used is not an empty table</b>: the row that the term creates is
 * empty (no binlog file, no position), and it means "no offset yet". A row that holds something
 * else that cannot be used (a file without a position, a position that is not a number) is a
 * broken offset: the storage throws {@link OffsetStoreCorruptedException} and the capture fails
 * fast. Answering "there is no offset" would make the capture start at the current position of
 * the source and skip the increments of the window.
 */
public class JdbcOffsetStore implements OffsetStore {

    private static final Logger LOG = Logger.getLogger(JdbcOffsetStore.class.getName());

    /**
     * The schema and the table name have to be plain identifiers; they come from the configuration
     * and are interpolated into the SQL (a placeholder is not allowed there).
     */
    private static final java.util.regex.Pattern IDENTIFIER = java.util.regex.Pattern.compile("[A-Za-z0-9_]{1,64}");

    private final String jdbcUrl;

    private final String username;

    private final String password;

    /**
     * The name of the table, without the schema.
     */
    private final String table;

    /**
     * The name of the table that holds the terms, without the schema.
     */
    private final String termTable;

    private final String schema;

    private final String sourceId;

    private final boolean autoCreate;

    private volatile Connection connection;

    private volatile JdbcDialect dialect;

    /**
     * Whether the schema and the tables have been created already (they are created once).
     */
    private volatile boolean ensured;

    private volatile long epoch;

    /**
     * Whether the warning about a lock that lives somewhere else has been logged already (it is
     * logged once, not on every term).
     */
    private volatile boolean warned;

    public JdbcOffsetStore(
            String jdbcUrl,
            String username,
            String password,
            String schema,
            String table,
            String sourceId,
            boolean autoCreate) {
        this(jdbcUrl, username, password, schema, table, defaultTermTable(table), sourceId, autoCreate);
    }

    public JdbcOffsetStore(
            String jdbcUrl,
            String username,
            String password,
            String schema,
            String table,
            String termTable,
            String sourceId,
            boolean autoCreate) {
        if (table == null || !IDENTIFIER.matcher(table).matches()) {
            throw new IllegalArgumentException("Invalid offset table name: " + table);
        }
        if (termTable == null || !IDENTIFIER.matcher(termTable).matches()) {
            throw new IllegalArgumentException("Invalid term table name: " + termTable);
        }
        if (schema != null && !schema.isBlank() && !IDENTIFIER.matcher(schema).matches()) {
            throw new IllegalArgumentException("Invalid offset schema name: " + schema);
        }
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.schema = schema == null ? "" : schema.trim();
        this.table = table;
        this.termTable = termTable;
        this.sourceId = sourceId;
        this.autoCreate = autoCreate;
    }

    /**
     * The default name of the table that holds the terms.
     *
     * @param table the name of the table of the offset
     * @return the name of the table of the terms
     */
    public static String defaultTermTable(String table) {
        return table + "_term";
    }

    /**
     * Reads the offset of this source.
     *
     * <p>A missing row is the first start of this source: there is no offset yet. A row that
     * <b>cannot be used</b> is not the same: the capture has to know that the offset was lost
     * (it fails fast), instead of starting at the current position of the source and skipping the
     * increments of the window.
     *
     * @return the offset, or {@code null} when there is none yet
     * @throws IllegalStateException when the offset cannot be read (a missing row is not a failure)
     * @throws OffsetStoreCorruptedException when the row holds a record that cannot be used
     */
    @Override
    public BinlogOffset load() {
        // The table may not exist yet (the first term creates it): then there is no offset, and
        // the answer is "none" instead of a failure.
        ensureTables();
        String sql =
                "SELECT binlog_file, binlog_position, gtid, event_ts FROM " + qualifiedTable() + " WHERE source_id = ?";
        try {
            Connection c = open();
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setString(1, sourceId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        // no row at all: this source has never been captured
                        return null;
                    }
                    String name = rs.getString(1);
                    long position = readLong(rs, 2);
                    String gtid = rs.getString(3);
                    long eventTs = readLong(rs, 4);
                    if (name == null || name.isBlank()) {
                        if (position == 0 && (gtid == null || gtid.isBlank()) && eventTs <= 0) {
                            // the row of a term that has not written an offset yet: there is no
                            // offset, and nothing was lost
                            return null;
                        }
                        throw new OffsetStoreCorruptedException("the offset of " + sourceId + " in " + table
                                + " cannot be used: the row does not hold a binlog file");
                    }
                    if (position <= 0) {
                        throw new OffsetStoreCorruptedException("the offset of " + sourceId + " in " + table
                                + " cannot be used: the position of the file " + name + " is " + position);
                    }
                    BinlogOffset offset = new BinlogOffset(name, position);
                    offset.setGtid(gtid == null ? "" : gtid);
                    offset.setEventTs(eventTs);
                    return offset;
                }
            }
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Failed to read the offset from " + table + ": " + e.getMessage(), e);
            // A read failure must not be mistaken for "there is no offset": the caller would then
            // start from the current position of the server and the increments in between would
            // be skipped silently. Only a missing row means "no offset yet".
            throw new IllegalStateException("Failed to read the offset from " + table + ": " + e.getMessage(), e);
        }
    }

    /**
     * Reads a number of the row of the offset.
     *
     * <p>A column that does not hold a number is a broken record, like a position that is not one:
     * the capture has to know that the offset was lost (it fails fast), instead of starting at the
     * current position of the source and skipping the increments of the window. The message says so,
     * because the exception of the driver ("For input string: ...") says nothing about the offset.
     *
     * @param rs     the row of the offset
     * @param column the column of the number
     * @return the number, 0 when the column is empty
     * @throws SQLException            when the row cannot be read
     * @throws OffsetStoreCorruptedException when the column does not hold a number
     */
    private long readLong(ResultSet rs, int column) throws SQLException {
        String text = rs.getString(column);
        if (text == null || text.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(text.trim());
        } catch (NumberFormatException e) {
            throw new OffsetStoreCorruptedException(
                    "the offset of " + sourceId + " in " + table + " cannot be used: the value of the column " + column
                            + " is '" + text + "', and it is not a number");
        }
    }

    /**
     * Saves the offset, fenced by the token of the current leadership term.
     *
     * <p>The write is refused when the token of the storage is not the one of this process: the
     * leader that has been replaced cannot overwrite the offset of the new leader.
     *
     * @param offset the offset; {@code null} means "ignore"
     * @throws OffsetFencedException       when another leader has taken over in the meantime
     * @throws OffsetStoreResetException   when the storage has been reset (the record of the offset
     *                                     is gone and the token is still there)
     * @throws IllegalStateException       when the offset cannot be written
     */
    @Override
    public void save(BinlogOffset offset) {
        if (offset == null || !offset.isValid()) {
            return;
        }
        if (epoch <= 0) {
            throw new IllegalStateException("beginTerm() must be called before the offset is saved");
        }
        // The write is fenced by the record of the term: the token of the leadership lives there,
        // and it does not travel with the backup of the offset. The check and the write are one
        // statement, so a leader that has been replaced cannot slip in between them.
        String update = "UPDATE " + qualifiedTable()
                + " SET binlog_file = ?, binlog_position = ?, gtid = ?, event_ts = ?, epoch = ?, updated_at = ?"
                + " WHERE source_id = ? AND (SELECT epoch FROM " + qualifiedTermTable() + " WHERE source_id = ?) = ?";
        try {
            Connection c = open();
            try (PreparedStatement ps = c.prepareStatement(update)) {
                ps.setString(1, offset.getFile());
                ps.setLong(2, offset.getPosition());
                ps.setString(3, offset.getGtid() == null ? "" : offset.getGtid());
                ps.setLong(4, offset.getEventTs());
                ps.setLong(5, epoch);
                ps.setLong(6, System.currentTimeMillis());
                ps.setString(7, sourceId);
                ps.setString(8, sourceId);
                ps.setLong(9, epoch);
                if (ps.executeUpdate() == 1) {
                    return;
                }
            }
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "Failed to save the offset into " + table + ": " + e.getMessage(), e);
            // A failed write must not be mistaken for a written offset: the capture would
            // believe that the batch is landed and would continue with the next one, and the
            // part of the stream in between would be lost on the next failover. The publisher
            // retries the batch instead (see the Redis and the ZooKeeper backend, they behave
            // the same way).
            throw new IllegalStateException("Failed to save the offset into " + table + ": " + e.getMessage(), e);
        }
        // 0 rows: the token has moved on, or the record of the offset is gone
        throw rejectedWrite();
    }

    /**
     * Starts a new leadership term: bumps the fencing token and keeps it locally.
     *
     * <p>The token is bumped in the record of the term, and the bump is atomic: two candidates
     * that try to take over at the same time cannot both get the same token.
     *
     * @return the new epoch
     * @throws OffsetStoreResetException when the storage has been reset: the record of the term is
     *                                    there and the record of the offset is not
     */
    @Override
    public long beginTerm() {
        return beginTerm(null);
    }

    /**
     * Starts a new leadership term, but only when the lock of the election is still held.
     *
     * <p>The token of a term may only be taken by the process that holds the leadership: a leader
     * that has been replaced (its lease expired while it was busy, its session was broken) must
     * not bump the token, because the token is what fences the <b>new</b> leader. The check of
     * the lock and the bump of the token are one transaction: the row of the term is locked while
     * the check runs, so a leader that lost the lock in the meantime cannot slip in between the
     * two.
     *
     * @param lock the lock of the election, or {@code null} when the leadership is not held
     * @return the new epoch
     * @throws OffsetFencedException     when the lock of the election is not held anymore
     * @throws OffsetStoreResetException when the storage has been reset: the record of the term is
     *                                    there and the record of the offset is not
     */
    @Override
    public long beginTerm(LeadershipLock lock) {
        ensureTables();
        LeadershipLock checked = checkable(lock) ? lock : null;
        try {
            Connection c = open();
            JdbcDialect d = dialect();
            boolean termExists = termRowExists();
            boolean offsetExists = rowExists();
            if (termExists && !offsetExists) {
                // The token is there and the offset is not: the storage has been emptied (or
                // restored from a backup) behind the back of the capture. The offset must not be
                // rebuilt here: the capture would not know where it is.
                throw resetException();
            }
            if (!offsetExists) {
                // the first start of this source: the row of the offset is created empty
                try (PreparedStatement ps = c.prepareStatement(d.insertIfAbsentSql(qualifiedTable()))) {
                    ps.setString(1, sourceId);
                    ps.executeUpdate();
                }
            }
            // The record of the term starts from the epoch of the offset, so that the token does
            // not go back when a deployment that ran the previous version is upgraded.
            try (PreparedStatement ps = c.prepareStatement(d.insertTermIfAbsentSql(qualifiedTermTable()))) {
                ps.setString(1, sourceId);
                ps.setLong(2, readOffsetEpoch());
                ps.executeUpdate();
            }
            long current = bumpTerm(checked);
            // The epoch column of the offset says which term owns the record. It fences the
            // replicas that run the previous version of the capture (they write the offset with
            // "WHERE epoch = ?").
            updateOffsetEpoch(current);
            this.epoch = current;
            LOG.info("New leadership term: source=" + sourceId + " epoch=" + current);
            return current;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to start a new leadership term: " + e.getMessage(), e);
        }
    }

    /**
     * Whether the lock of the election can be checked from here.
     *
     * <p>The lock is only checked when it lives in the same database as the offset: the check
     * reads the lock of the database of the election, and it cannot read the lock of another one.
     * When the election and the offset do not live in the same database, the check is skipped (the
     * deployment is not broken by it, it just does not get the extra fence) and a warning says so.
     *
     * @param lock the lock of the election
     * @return whether the lock can be checked
     */
    private boolean checkable(LeadershipLock lock) {
        if (lock == null || !lock.present()) {
            return false;
        }
        if (!"jdbc".equals(lock.backend()) || !lock.instance().equals(jdbcUrl)) {
            if (!warned) {
                warned = true;
                LOG.warning("The lock of the election (" + lock + ") does not live in the database of the offset ("
                        + jdbcUrl + "): the fencing token of a term is not bound to the lock of the election");
            }
            return false;
        }
        return true;
    }

    /**
     * @return the fencing token of the current term (0 when no term has been started)
     */
    @Override
    public long epoch() {
        return epoch;
    }

    /**
     * The token of the term that is stored right now.
     *
     * <p>It is the token of the table of the terms, not the token of this process: a standby reads
     * it and sees the term of the leader it waits for.
     *
     * @return the token of the stored term (0 when the storage holds no term)
     */
    @Override
    public long currentEpoch() {
        // The table of the terms may not exist yet (the first term creates it): then there is no
        // term, and the answer is "none" instead of a failure.
        ensureTables();
        try {
            return readTermEpoch();
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read the term of " + sourceId + ": " + e.getMessage(), e);
        }
    }

    /**
     * @return the identity of the stream this store belongs to
     */
    public String sourceId() {
        return sourceId;
    }

    @Override
    public String type() {
        return "jdbc";
    }

    /**
     * The table lives in a database that every replica of the same job sees, so the offset is
     * shared.
     *
     * @return always {@code true}
     */
    @Override
    public boolean shared() {
        return true;
    }

    @Override
    public void close() {
        Connection c = this.connection;
        this.connection = null;
        if (c != null) {
            try {
                c.close();
            } catch (SQLException e) {
                LOG.log(Level.FINE, "Failed to close the offset connection", e);
            }
        }
    }

    /**
     * Opens the connection (reconnecting when the previous one is gone).
     *
     * @return the connection
     * @throws SQLException when the connection cannot be established
     */
    private Connection open() throws SQLException {
        Connection c = this.connection;
        if (c != null && !c.isClosed()) {
            return c;
        }
        synchronized (this) {
            c = this.connection;
            if (c != null && !c.isClosed()) {
                return c;
            }
            c = DriverManager.getConnection(JdbcUrls.withTimeouts(jdbcUrl), username, password);
            c.setAutoCommit(true);
            this.connection = c;
            return c;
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
        LOG.info("The offset table " + table + " lives in a " + d.name() + " database (" + jdbcUrl + ")");
        return d;
    }

    /**
     * Bumps the token of the term.
     *
     * <p>The bump and the read of the token are one transaction: the row is locked while the
     * transaction runs, so two candidates that try to take over at the same time cannot get the
     * same token (the one that waits gets the next one).
     *
     * <p>When the lock of the election is given, it is checked <b>inside</b> that transaction: the
     * check and the bump are one operation, so a leader that has lost the lock in the meantime
     * cannot bump the token of the term (the token is what fences the new leader).
     *
     * <p>The transaction runs on a connection of its own: the connection of the store is shared
     * with the writes of the offset, and a transaction that would commit or roll back the writes
     * of another thread would be a surprise.
     *
     * @param lock the lock of the election, or {@code null} when the lock is not checked
     * @return the new epoch
     * @throws SQLException          when the token cannot be bumped
     * @throws OffsetFencedException when the lock of the election is not held anymore
     */
    private long bumpTerm(LeadershipLock lock) throws SQLException {
        try (Connection c = DriverManager.getConnection(JdbcUrls.withTimeouts(jdbcUrl), username, password)) {
            c.setAutoCommit(false);
            try {
                long current;
                try (PreparedStatement ps = c.prepareStatement(
                        "SELECT epoch FROM " + qualifiedTermTable() + " WHERE source_id = ? FOR UPDATE")) {
                    ps.setString(1, sourceId);
                    try (ResultSet rs = ps.executeQuery()) {
                        current = rs.next() ? rs.getLong(1) : 0L;
                    }
                }
                if (lock != null && !dialect().lockHeldBy(c, lock.key(), lock.owner())) {
                    // The lock of the election is not held by this process anymore: the token of
                    // the term may not be taken here, the leader that holds it has to take it.
                    throw new OffsetFencedException("The leadership of " + sourceId + " is not held anymore (the lock "
                            + lock.key() + " is not held by the session " + lock.owner()
                            + "): the fencing token of the term is not taken");
                }
                long next = current + 1;
                try (PreparedStatement ps = c.prepareStatement(
                        "UPDATE " + qualifiedTermTable() + " SET epoch = ?, updated_at = ? WHERE source_id = ?")) {
                    ps.setLong(1, next);
                    ps.setLong(2, System.currentTimeMillis());
                    ps.setString(3, sourceId);
                    ps.executeUpdate();
                }
                c.commit();
                return next;
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);
            }
        }
    }

    /**
     * @return the token of the term that is stored right now (0 when there is no record of the term)
     * @throws SQLException when the token cannot be read
     */
    private long readTermEpoch() throws SQLException {
        Connection c = open();
        try (PreparedStatement ps =
                c.prepareStatement("SELECT epoch FROM " + qualifiedTermTable() + " WHERE source_id = ?")) {
            ps.setString(1, sourceId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return 0L;
                }
                return rs.getLong(1);
            }
        }
    }

    /**
     * @return whether the record of the term exists
     * @throws SQLException when the record cannot be read
     */
    private boolean termRowExists() throws SQLException {
        Connection c = open();
        try (PreparedStatement ps =
                c.prepareStatement("SELECT 1 FROM " + qualifiedTermTable() + " WHERE source_id = ?")) {
            ps.setString(1, sourceId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /**
     * @return the epoch that the record of the offset carries
     * @throws SQLException when the record cannot be read
     */
    private long readOffsetEpoch() throws SQLException {
        Connection c = open();
        try (PreparedStatement ps =
                c.prepareStatement("SELECT epoch FROM " + qualifiedTable() + " WHERE source_id = ?")) {
            ps.setString(1, sourceId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return 0L;
                }
                return rs.getLong(1);
            }
        }
    }

    /**
     * Writes the token of the term into the epoch column of the record of the offset.
     *
     * @param epoch the token of the term
     * @throws SQLException when the record cannot be written
     */
    private void updateOffsetEpoch(long epoch) throws SQLException {
        Connection c = open();
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE " + qualifiedTable() + " SET epoch = ?, updated_at = ? WHERE source_id = ?")) {
            ps.setLong(1, epoch);
            ps.setLong(2, System.currentTimeMillis());
            ps.setString(3, sourceId);
            ps.executeUpdate();
        }
    }

    private boolean rowExists() throws SQLException {
        Connection c = open();
        try (PreparedStatement ps = c.prepareStatement("SELECT 1 FROM " + qualifiedTable() + " WHERE source_id = ?")) {
            ps.setString(1, sourceId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /**
     * The reason why the write of the offset was refused.
     *
     * <p>The write touches no row when the token of the storage is not the one of this process, or
     * when the record of the offset is gone. The two cases are told apart by reading the token
     * again: a token that is not the one of this process means that another leader has taken over,
     * a token that is still the one of this process means that the record of the offset is gone
     * and that the storage has been reset.
     *
     * @return the exception of the refused write
     */
    private RuntimeException rejectedWrite() {
        long current;
        try {
            current = readTermEpoch();
        } catch (SQLException e) {
            return new IllegalStateException("Failed to read the term of " + sourceId + ": " + e.getMessage(), e);
        }
        if (current != 0L && current != epoch) {
            return new OffsetFencedException("The offset write was rejected: the leadership of " + sourceId
                    + " has been taken over (epoch " + epoch + " is not the current one, it is " + current + ")");
        }
        return resetException();
    }

    /**
     * The reason why the storage cannot be used: the record of the offset is gone and the record
     * of the term is still there, so the storage has been emptied (or restored) behind the back
     * of the capture.
     *
     * @return the exception
     */
    private OffsetStoreResetException resetException() {
        return new OffsetStoreResetException("The offset of " + sourceId + " is gone from " + table
                + " while the term " + epoch + " is still the current one: the storage has been reset (it was"
                + " emptied, or it was restored from a backup). The offset is not written: the capture does not know"
                + " where it is. Restore the record of the offset, or empty the record of the term as well (the"
                + " capture then starts from the beginning, and the window that was lost is lost).");
    }

    /**
     * Creates the schema and the tables when they do not exist yet.
     *
     * <p>A failure is only a warning: the tables usually exist already and the account is not
     * allowed to create schemas or tables. The first write then fails loudly (the capture does not
     * take over without a usable offset storage).
     */
    private void ensureTables() {
        if (!autoCreate || ensured) {
            return;
        }
        try {
            Connection c = open();
            JdbcDialect d = dialect();
            if (!schema.isBlank()) {
                try (Statement st = c.createStatement()) {
                    st.execute(d.createSchemaSql(schema));
                } catch (SQLException e) {
                    LOG.log(
                            Level.WARNING,
                            "Failed to create the offset schema " + schema
                                    + " (create it manually if the account is not allowed to): " + e.getMessage());
                }
            }
            try (Statement st = c.createStatement()) {
                st.execute(d.createTableSql(d.qualifiedName(schema, table)));
                st.execute(d.createTermTableSql(d.qualifiedName(schema, termTable)));
            }
        } catch (SQLException e) {
            LOG.log(
                    Level.WARNING,
                    "Failed to create the offset tables " + table + " and " + termTable
                            + " (create them manually if the account is not allowed to): " + e.getMessage());
        }
        // The attempt is enough: when the tables could not be created, the first read reports it.
        ensured = true;
    }

    /**
     * The fully qualified name of the offset table, quoted the way the dialect wants it.
     *
     * @return the qualified name, e.g. {@code `cdc`.`cdc_offset`} or {@code "cdc"."cdc_offset"}
     */
    private String qualifiedTable() {
        try {
            return dialect().qualifiedName(schema, table);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read the dialect of " + jdbcUrl + ": " + e.getMessage(), e);
        }
    }

    /**
     * The fully qualified name of the table of the terms, quoted the way the dialect wants it.
     *
     * @return the qualified name, e.g. {@code `cdc`.`cdc_offset_term`} or {@code "cdc"."cdc_offset_term"}
     */
    private String qualifiedTermTable() {
        try {
            return dialect().qualifiedName(schema, termTable);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read the dialect of " + jdbcUrl + ": " + e.getMessage(), e);
        }
    }
}
