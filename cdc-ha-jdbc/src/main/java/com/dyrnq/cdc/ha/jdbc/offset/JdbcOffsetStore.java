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
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;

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
 *   epoch           BIGINT       NOT NULL DEFAULT 0,   -- fencing token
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

    private final String schema;

    private final String sourceId;

    private final boolean autoCreate;

    private volatile Connection connection;

    private volatile JdbcDialect dialect;

    /**
     * Whether the schema and the table have been created already (they are created once).
     */
    private volatile boolean ensured;

    private volatile long epoch;

    public JdbcOffsetStore(
            String jdbcUrl,
            String username,
            String password,
            String schema,
            String table,
            String sourceId,
            boolean autoCreate) {
        if (table == null || !IDENTIFIER.matcher(table).matches()) {
            throw new IllegalArgumentException("Invalid offset table name: " + table);
        }
        if (schema != null && !schema.isBlank() && !IDENTIFIER.matcher(schema).matches()) {
            throw new IllegalArgumentException("Invalid offset schema name: " + schema);
        }
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.schema = schema == null ? "" : schema.trim();
        this.table = table;
        this.sourceId = sourceId;
        this.autoCreate = autoCreate;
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
        ensureTable();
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
                    long position = rs.getLong(2);
                    String gtid = rs.getString(3);
                    long eventTs = rs.getLong(4);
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
     * Saves the offset, fenced by the epoch of the current leadership term.
     *
     * @param offset the offset; {@code null} means "ignore"
     * @throws OffsetFencedException  when another leader has taken over in the meantime
     * @throws IllegalStateException when the offset cannot be written
     */
    @Override
    public void save(BinlogOffset offset) {
        if (offset == null || !offset.isValid()) {
            return;
        }
        if (epoch <= 0) {
            throw new IllegalStateException("beginTerm() must be called before the offset is saved");
        }
        String update = "UPDATE " + qualifiedTable()
                + " SET binlog_file = ?, binlog_position = ?, gtid = ?, event_ts = ?, updated_at = ?"
                + " WHERE source_id = ? AND epoch = ?";
        try {
            Connection c = open();
            try (PreparedStatement ps = c.prepareStatement(update)) {
                ps.setString(1, offset.getFile());
                ps.setLong(2, offset.getPosition());
                ps.setString(3, offset.getGtid() == null ? "" : offset.getGtid());
                ps.setLong(4, offset.getEventTs());
                ps.setLong(5, System.currentTimeMillis());
                ps.setString(6, sourceId);
                ps.setLong(7, epoch);
                if (ps.executeUpdate() == 1) {
                    return;
                }
                // 0 rows: either the row does not exist (it was deleted) or the epoch has moved
                if (!rowExists()) {
                    insert(offset);
                    return;
                }
                throw new OffsetFencedException("The offset write was rejected: the leadership of " + sourceId
                        + " has been taken over (epoch " + epoch + " is not the current one)");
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
    }

    /**
     * Starts a new leadership term: bumps the fencing token and keeps it locally.
     *
     * @return the new epoch
     */
    @Override
    public long beginTerm() {
        ensureTable();
        try {
            Connection c = open();
            JdbcDialect d = dialect();
            try (PreparedStatement ps = c.prepareStatement(d.insertIfAbsentSql(qualifiedTable()))) {
                ps.setString(1, sourceId);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE " + qualifiedTable() + " SET epoch = epoch + 1, updated_at = ? WHERE source_id = ?")) {
                ps.setLong(1, System.currentTimeMillis());
                ps.setString(2, sourceId);
                ps.executeUpdate();
            }
            long current = readEpoch();
            this.epoch = current;
            LOG.info("New leadership term: source=" + sourceId + " epoch=" + current);
            return current;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to start a new leadership term: " + e.getMessage(), e);
        }
    }

    /**
     * @return the fencing token of the current term (0 when no term has been started)
     */
    @Override
    public long epoch() {
        return epoch;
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

    private long readEpoch() throws SQLException {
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

    private boolean rowExists() throws SQLException {
        Connection c = open();
        try (PreparedStatement ps = c.prepareStatement("SELECT 1 FROM " + qualifiedTable() + " WHERE source_id = ?")) {
            ps.setString(1, sourceId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private void insert(BinlogOffset offset) throws SQLException {
        String sql = "INSERT INTO " + qualifiedTable()
                + " (source_id, binlog_file, binlog_position, gtid, event_ts, epoch, updated_at)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?)";
        Connection c = open();
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, sourceId);
            ps.setString(2, offset.getFile());
            ps.setLong(3, offset.getPosition());
            ps.setString(4, offset.getGtid() == null ? "" : offset.getGtid());
            ps.setLong(5, offset.getEventTs());
            ps.setLong(6, epoch);
            ps.setLong(7, System.currentTimeMillis());
            ps.executeUpdate();
        } catch (SQLException e) {
            // Somebody else created the row in the meantime: the epoch has to be re-read, the
            // write is either accepted (same term) or rejected (the term has moved on)
            long current = readEpoch();
            if (current != epoch) {
                throw new OffsetFencedException("The offset write was rejected: the leadership of " + sourceId
                        + " has been taken over (epoch " + epoch + " is not the current one)");
            }
            throw e;
        }
    }

    /**
     * Creates the schema and the table when they do not exist yet.
     *
     * <p>A failure is only a warning: the table usually exists already and the account is not
     * allowed to create schemas or tables. The first write then fails loudly (the capture does not
     * take over without a usable offset storage).
     */
    private void ensureTable() {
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
            String ddl = d.createTableSql(d.qualifiedName(schema, table));
            try (Statement st = c.createStatement()) {
                st.execute(ddl);
            }
        } catch (SQLException e) {
            LOG.log(
                    Level.WARNING,
                    "Failed to create the offset table " + table
                            + " (create it manually if the account is not allowed to): " + e.getMessage());
        }
        // The attempt is enough: when the table could not be created, the first read reports it.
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
}
