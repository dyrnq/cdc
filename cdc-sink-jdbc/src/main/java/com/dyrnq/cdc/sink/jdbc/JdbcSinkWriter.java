package com.dyrnq.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.KeyEncoder;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.RowConstants;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SinkWriter;
import com.dyrnq.cdc.spi.sink.SkippedRecordHandler;

/**
 * The landing of the changes into a JDBC database.
 *
 * <p>It is the generic implementation: it works with every database that has a JDBC driver, the
 * differences between them are in the {@link JdbcDialect}.
 *
 * <h2>The model of the landing</h2>
 *
 * <p>The body of a message only carries the <b>values</b> of a row, so the types and the primary
 * key come from the {@code cdc.schema} header (the way the Debezium JDBC sink reads them out of
 * the schema of the record). The sink:
 *
 * <ol>
 *     <li>groups the records of the batch by the table of the destination, <b>keeping the order of
 *         the binlog</b>: the records of a table that follow each other are written together, and
 *         a change of table closes the group that waits. A transaction of the source that touches
 *         several tables is therefore written in the order of the source, and a change that
 *         refers to a row of another table is written after the row it refers to;</li>
 *     <li>applies the DDL of the source when {@code apply-ddl} is on;</li>
 *     <li>creates the table of the destination when it does not exist yet (out of the schema of
 *         the source), adds the columns that are missing and widens the ones that are too
 *         narrow;</li>
 *     <li>writes the rows with an upsert whose conflict target is the primary key of the source
 *         (or the technical key column, when the source table has no primary key); the primary key
 *         of the destination is aligned with the one of the source, so that the conflict target
 *         exists;</li>
 *     <li>deletes the rows of the deletes.</li>
 * </ol>
 *
 * <h2>The transaction</h2>
 *
 * <p>The whole batch is one transaction: it is committed when every record of it has been
 * written, and rolled back when one of them fails. The sink only commits the offset of the
 * consumer after {@link #write(List)} has returned, so a failure replays the whole batch - which
 * is why the landing has to be idempotent. The upsert by the primary key is idempotent; the
 * delete of a row that is not there is idempotent as well.
 *
 * <p>{@code error-policy=skip} changes the granularity: the rows are written one by one, each of
 * them in a savepoint, and the row that fails is logged and skipped. The rest of the batch is
 * committed as usual. The skipped row is reported to the sink, so that it is written to the dead
 * letter.
 *
 * <p><b>A failure that is permanent</b>: a row that does not fit the destination (a value that is
 * too long, a constraint that is broken, a value that cannot be converted to the type of the
 * column) fails in the same way on every attempt. The landing finds it (the rows are written one
 * by one when the batch fails) and throws a {@link NonRetryableException} with it, so that the
 * sink can apply its landing policy: it waits for an operator or it writes the row to the dead
 * letter and goes on with the rest of the batch. A failure that is transient (the destination is
 * down, a lock is held) is never classified as permanent: the whole batch is retried, so that no
 * row is lost.
 */
public class JdbcSinkWriter implements SinkWriter {

    private static final Logger LOG = Logger.getLogger(JdbcSinkWriter.class.getName());

    /**
     * The options of the landing.
     */
    protected final JdbcSinkOptions options;

    /**
     * The dialect of the destination.
     */
    protected final JdbcDialect dialect;

    /**
     * The binding of the values to the parameters of the statements.
     */
    protected final ValueBinder binder;

    /**
     * The evolution of the schema of the destination.
     */
    protected final SchemaEvolution evolution;

    /**
     * The planner of the changes: the columns that are written and the conflict target.
     */
    protected final WritePlanner planner;

    /**
     * The renames of the tables of the destination.
     */
    private final TableRenamer renamer;

    /**
     * The report of the changes that are skipped: they are written to the dead letter by the
     * sink.
     */
    protected final SkippedRecordHandler skipped;

    /**
     * The tables of the destination, by name; the metadata is read once and kept until the
     * schema of the source changes.
     */
    private final Map<String, DestTable> tables = new HashMap<>();

    /**
     * The schema of the source each table of the destination was synchronized with.
     */
    private final Map<String, TableSchemaInfo> synced = new HashMap<>();

    private Connection connection;

    /**
     * The last table whose update could not be traced back to the row it replaces.
     *
     * <p>The warning about it is written once per table: the condition does not change from one
     * row to the other.
     */
    private String lastUnknownIdentity = "";

    /**
     * Creates the landing.
     *
     * @param context the context of the landing
     * @throws Exception when the options are wrong or the destination cannot be reached
     */
    public JdbcSinkWriter(SinkContext context) throws Exception {
        this(JdbcSinkOptions.from(context.options()), context.skipped());
    }

    /**
     * Creates the landing.
     *
     * @param options the options of the landing
     * @throws Exception when the options are wrong or the destination cannot be reached
     */
    protected JdbcSinkWriter(JdbcSinkOptions options) throws Exception {
        this(options, null);
    }

    /**
     * Creates the landing.
     *
     * @param options the options of the landing
     * @param skipped the report of the changes that are skipped, {@code null} when there is none
     * @throws Exception when the options are wrong or the destination cannot be reached
     */
    protected JdbcSinkWriter(JdbcSinkOptions options, SkippedRecordHandler skipped) throws Exception {
        this.options = options;
        this.skipped = skipped == null ? SkippedRecordHandler.NOOP : skipped;
        this.connection = connect(options);
        this.dialect = detectDialect(this.connection, options);
        this.binder = new ValueBinder(dialect);
        this.evolution = new SchemaEvolution(dialect, options);
        this.planner = new WritePlanner(options);
        this.renamer = new TableRenamer(this.dialect);
        LOG.info("The JDBC landing is ready: " + options.describe() + ", the database is " + dialect.name());
    }

    /**
     * Opens the connection to the destination.
     *
     * @param options the options of the landing
     * @return the connection
     * @throws SQLException when the destination cannot be reached
     */
    protected Connection connect(JdbcSinkOptions options) throws SQLException {
        if (!options.driver().isEmpty()) {
            try {
                Class.forName(options.driver());
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException(
                        "The JDBC driver " + options.driver() + " is not on the classpath of the sink", e);
            }
        }
        Properties properties = new Properties();
        if (!options.username().isEmpty()) {
            properties.setProperty("user", options.username());
        }
        if (!options.password().isEmpty()) {
            properties.setProperty("password", options.password());
        }
        if (options.connectTimeoutMs() > 0) {
            // the drivers of MySQL and PostgreSQL read the timeout in seconds
            properties.setProperty("connectTimeout", String.valueOf(Math.max(1, options.connectTimeoutMs() / 1000)));
        }
        Connection conn = DriverManager.getConnection(options.url(), properties);
        conn.setAutoCommit(true);
        return conn;
    }

    /**
     * Finds out which database the connection talks to.
     *
     * @param connection the connection to the destination
     * @param options    the options of the landing
     * @return the dialect
     * @throws SQLException when the connection cannot be reached
     */
    protected JdbcDialect detectDialect(Connection connection, JdbcSinkOptions options) throws SQLException {
        return JdbcDialects.detect(connection, options.url());
    }

    @Override
    public void write(List<SinkRecord> records) throws Exception {
        if (records == null || records.isEmpty()) {
            return;
        }
        if (LOG.isLoggable(Level.FINE)) {
            LOG.fine("landing " + records.size() + " records: " + describe(records));
        }
        Connection conn = connection();
        boolean autoCommit = conn.getAutoCommit();
        conn.setAutoCommit(false);
        try {
            for (Group group : group(records, options)) {
                process(conn, group);
            }
            conn.commit();
        } catch (Exception e) {
            rollback(conn);
            // The transaction was rolled back: the metadata of the tables is not valid any more
            // (a table that was created in it is gone, a column that was added is not there).
            forgetAll();
            throw e;
        } finally {
            restore(conn, autoCommit);
        }
    }

    /**
     * Renders a batch for the log: the number of the changes per operation and the tables they
     * belong to.
     *
     * @param records the batch
     * @return the description of the batch
     */
    private static String describe(List<SinkRecord> records) {
        int insert = 0;
        int update = 0;
        int delete = 0;
        int ddl = 0;
        Set<String> tables = new LinkedHashSet<>();
        for (SinkRecord record : records) {
            tables.add(record.database() + "." + record.table());
            if (record.isDdl()) {
                ddl++;
            } else if (record.op() == OpType.INSERT) {
                insert++;
            } else if (record.op() == OpType.UPDATE_AFTER || record.op() == OpType.UPDATE_BEFORE) {
                update++;
            } else if (record.op() == OpType.DELETE) {
                delete++;
            }
        }
        return "insert=" + insert + " update=" + update + " delete=" + delete + " ddl=" + ddl + " tables="
                + (tables.isEmpty() ? "-" : String.join(",", tables));
    }

    /**
     * Lands the records of one table of the destination.
     *
     * @param conn  the connection to the destination
     * @param group the records of one table
     * @throws Exception when the landing fails
     */
    private void process(Connection conn, Group group) throws Exception {
        List<Action> actions = new ArrayList<>();
        for (SinkRecord record : group.records) {
            if (record.isDdl()) {
                // the rows that are waiting are written before the DDL: the DDL may change the
                // table they are written to
                land(conn, group.schema, group.table, actions);
                actions.clear();
                applyDdl(conn, record, group);
                forget(group);
                continue;
            }
            TableSchemaInfo source = schemaOf(record);
            DestTable dest;
            try {
                dest = ensureTable(conn, group.schema, group.table, source);
            } catch (SQLException e) {
                if (SqlErrors.isPermanent(e)) {
                    // The table of the destination cannot be made to fit the schema of the
                    // source: it will not fit on the next attempt either. The failure is
                    // permanent, so that the policy of the landing decides what happens to the
                    // change (it waits for an operator, or it goes to the dead letter).
                    throw new NonRetryableException(
                            record, "the schema of the destination cannot be evolved: " + e.getMessage(), e);
                }
                // the destination is busy or gone: the batch is written again
                throw e;
            }
            actions.add(new Action(record, plan(record, source, dest)));
        }
        land(conn, group.schema, group.table, actions);
    }

    /**
     * Writes the rows of one table.
     *
     * <p>The rows are written in the order of the binlog: the upserts that follow each other are
     * batched, a delete is written on its own (the row it removes may have been written by the
     * upsert before it).
     *
     * <p>The changes of one row are folded: only the last one of a batch is written. The ones
     * before it are overwritten by it anyway, and PostgreSQL refuses a statement that touches the
     * same row twice ({@code ON CONFLICT DO UPDATE cannot affect row a second time}). The row is
     * identified by the values of the conflict target, encoded in an unambiguous way (see
     * {@link #foldKey(Action)}): two different rows are never folded together, and one of them
     * is never lost.
     *
     * <p>A change that cannot be identified (the conflict target is the technical key column and
     * the change carries no key) is refused: folding it with the other changes that cannot be
     * identified either would write one of them and lose the others without a trace.
     *
     * <p><b>An update whose row changed its identity</b> (its primary key changed) is written in
     * two steps: the row the update replaces is deleted, then the new row is written. Without
     * the delete, the row of the destination would keep the old primary key next to the new one.
     *
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param table   the table of the destination
     * @param actions the changes to write
     * @throws Exception when the landing fails
     */
    protected void land(Connection conn, String schema, String table, List<Action> actions) throws Exception {
        if (actions == null || actions.isEmpty()) {
            return;
        }
        Map<String, Action> pending = new LinkedHashMap<>();
        String signature = null;
        for (Action action : actions) {
            // A change that cannot be identified is not landed: it would be folded with the
            // changes of the other rows that cannot be identified either, and only one of them
            // would be written
            checkLandable(action);
            String current = action.plan.signature();
            if (pending.isEmpty()) {
                signature = current;
            } else if (!current.equals(signature)) {
                // the schema of the source changed in the middle of the batch: the rows that wait
                // are written with the statement of their own plan
                flush(conn, schema, table, new ArrayList<>(pending.values()));
                pending.clear();
                signature = current;
            }
            if (action.record.op() == OpType.DELETE) {
                flush(conn, schema, table, new ArrayList<>(pending.values()));
                pending.clear();
                signature = null;
                deleteRow(conn, schema, table, action);
            } else {
                replace(conn, schema, table, action, pending);
                pending.put(foldKey(action), action);
                if (pending.size() >= options.batchSize()) {
                    flush(conn, schema, table, new ArrayList<>(pending.values()));
                    pending.clear();
                    signature = null;
                }
            }
        }
        flush(conn, schema, table, new ArrayList<>(pending.values()));
    }

    /**
     * Refuses a change that cannot be landed.
     *
     * <p>The conflict target is the technical key column when the source table has no primary
     * key: the row of the destination is identified by the key of the message. A change that has
     * no key (the capture does not publish one) cannot be identified:
     *
     * <ul>
     *     <li>the key column would be written as NULL, and a NULL never matches a unique index:
     *     the upsert would insert a new row for every change, and the rows of the destination
     *     would pile up;</li>
     *     <li>the changes of the batch would be folded by an empty key: they would all look like
     *     the same row, and only the last one of them would be written - the others would be lost
     *     without a trace.</li>
     * </ul>
     *
     * <p>Such a change is not landed: the failure is for good, so the sink applies its landing
     * policy (the change waits for an operator, or it goes to the dead letter and the rest of the
     * batch is landed).
     *
     * @param action the change
     * @throws NonRetryableException when the change cannot be landed
     */
    static void checkLandable(Action action) {
        WritePlan plan = action.plan;
        if (!plan.technicalKey) {
            // the conflict target is a column of the source: the row is identified by its values
            return;
        }
        String key = action.record.key();
        if (key != null && !key.isBlank()) {
            return;
        }
        throw new NonRetryableException(
                action.record,
                "the change has no key, so the row of the destination cannot be identified: the conflict target is the"
                        + " technical key column (the table of the source has no primary key) and the change carries no"
                        + " key (a capture that builds no key: cdc.capture.mysql.key-strategy=NONE). The change cannot be"
                        + " landed.");
    }

    /**
     * Removes the row that an update replaces, when the update changed its identity.
     *
     * <p>The identity of a row is the conflict target of the upsert: the primary key of the
     * source, or the technical key column (the whole row) when the source table has no primary
     * key. When the identity of the row before the change is not the identity of the row after
     * it, the row of the destination that carries the old identity has to be removed: it is not
     * the row the update writes.
     *
     * <p>The rows that wait are written before the delete, so that the order of the binlog is
     * kept: the row that is deleted may have been written by an upsert of the same batch.
     *
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param table   the table of the destination
     * @param action  the change
     * @param pending the rows that wait to be written
     * @throws Exception when the row cannot be deleted
     */
    private void replace(Connection conn, String schema, String table, Action action, Map<String, Action> pending)
            throws Exception {
        if (action.record.op() != OpType.UPDATE_AFTER) {
            return;
        }
        List<Object> oldIdentity = beforeIdentity(action);
        if (oldIdentity == null) {
            // The row the update replaces cannot be identified: the row of the destination is
            // not replaced, the change is appended. It has to be said, otherwise the destination
            // silently keeps a row that the source does not have any more.
            warnUnknownIdentity(action);
            return;
        }
        if (sameIdentity(oldIdentity, identity(action))) {
            // the row keeps its identity: the upsert replaces it
            return;
        }
        flush(conn, schema, table, new ArrayList<>(pending.values()));
        pending.clear();
        deleteIdentity(conn, schema, table, action, oldIdentity);
    }

    /**
     * The values of the conflict target of the row before the change.
     *
     * @param action the change
     * @return the values, {@code null} when the identity of the row before the change is not
     *         known (the capture did not publish the image before the change, or it does not
     *         carry the columns of the conflict target)
     */
    private List<Object> beforeIdentity(Action action) {
        WritePlan plan = action.plan;
        if (plan.technicalKey) {
            // the conflict target is the technical key column: it holds the key of the message
            String beforeKey = action.record.beforeKey();
            return beforeKey == null ? null : List.of(beforeKey);
        }
        Map<String, Object> before = action.record.before();
        if (before.isEmpty()) {
            return null;
        }
        List<Object> values = new ArrayList<>(plan.keyColumns.size());
        for (String key : plan.keyColumns) {
            if (!before.containsKey(key)) {
                // the value of the column before the change is not known
                return null;
            }
            values.add(before.get(key));
        }
        return values;
    }

    /**
     * The values of the conflict target of the row after the change.
     *
     * @param action the change
     * @return the values
     */
    private static List<Object> identity(Action action) {
        WritePlan plan = action.plan;
        List<Object> values = new ArrayList<>(plan.keyColumns.size());
        for (String key : plan.keyColumns) {
            values.add(
                    plan.technicalKey
                            ? action.record.key()
                            : action.record.row().get(key));
        }
        return values;
    }

    /**
     * Whether two identities are the same.
     *
     * <p>The values are compared as texts: the image before the change and the image after it
     * come from the same source, but the types of the JSON are not always the same (a number
     * that does not fit in an integer is a long on one side and a decimal on the other).
     *
     * @param left  the first identity
     * @param right the second identity
     * @return whether they are the same
     */
    private static boolean sameIdentity(List<Object> left, List<Object> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            if (!text(left.get(i)).equals(text(right.get(i)))) {
                return false;
            }
        }
        return true;
    }

    private static String text(Object value) {
        return value == null ? "" : String.valueOf(value);
    }

    /**
     * Deletes the row that an update replaces.
     *
     * @param conn     the connection to the destination
     * @param schema   the schema of the destination
     * @param table    the table of the destination
     * @param action   the change
     * @param identity the values of the conflict target of the row before the change
     * @throws SQLException when the row cannot be deleted
     */
    private void deleteIdentity(Connection conn, String schema, String table, Action action, List<Object> identity)
            throws SQLException {
        WritePlan plan = action.plan;
        String sql = dialect.deleteSql(dialect.qualifiedName(schema, table), plan.keyColumns);
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            int index = 1;
            for (String key : plan.keyColumns) {
                Object value = identity.get(index - 1);
                bindValue(statement, index, key, plan.source(key), plan.target(key), value, action.record);
                index++;
            }
            statement.executeUpdate();
        }
    }

    /**
     * Says that the row an update replaces could not be identified.
     *
     * <p>The line is written once per table: the condition does not change from one row to the
     * other, and one line per row would drown the log.
     *
     * @param action the change
     */
    private void warnUnknownIdentity(Action action) {
        String detail = action.record.database() + "." + action.record.table();
        if (detail.equals(lastUnknownIdentity)) {
            return;
        }
        lastUnknownIdentity = detail;
        LOG.log(
                Level.WARNING,
                "The row that the update replaces cannot be identified, so the change is appended and the row of the"
                        + " destination is not replaced: " + detail
                        + ". The capture has to publish the image before the change (binlog_row_image=FULL),"
                        + " and the table has to have a primary key.");
    }

    /**
     * The key that identifies the row of a change: the values of the columns of the conflict
     * target.
     *
     * <p><b>The values are encoded in an unambiguous way</b> (the type and the length of every
     * value), the same way the key of a message is encoded. A plain join of the values cannot
     * do that: a value that holds the separator makes the keys of two different rows identical
     * ({@code ("x|y", "z")} and {@code ("x", "y|z")} both give {@code x|y|z}), and a NULL and an
     * empty text are the same thing in such a join as well.
     *
     * <p>Two different rows that share a key are folded: only the last one of them is written,
     * and the other one is lost without a trace. The key has to tell them apart.
     *
     * @param action the change
     * @return the key of the row
     */
    static String foldKey(Action action) {
        return KeyEncoder.encode(identity(action));
    }

    /**
     * Writes the rows that wait.
     *
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param table   the table of the destination
     * @param pending the rows to write
     * @throws SQLException when the rows cannot be written
     */
    protected void flush(Connection conn, String schema, String table, List<Action> pending) throws Exception {
        if (pending.isEmpty()) {
            return;
        }
        WritePlan plan = pending.get(0).plan;
        if (plan.splitInsert) {
            // The statement of the dialect cannot name its conflict target: the rows that are
            // in the destination are updated and the new ones are inserted.
            flushSplit(conn, schema, table, pending, plan);
            return;
        }
        String sql = dialect.upsertSql(dialect.qualifiedName(schema, table), plan.columnNames(), plan.keyColumns);
        if (options.errorSkip()) {
            skipBrokenRows(conn, sql, pending);
            return;
        }
        Savepoint batch = null;
        try {
            batch = conn.setSavepoint();
        } catch (SQLException e) {
            // the driver does not know the savepoints: the batch is written as it is
            LOG.fine("The connection does not support the savepoints: " + e.getMessage());
        }
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            for (Action action : pending) {
                bindRow(statement, action);
                statement.addBatch();
            }
            statement.executeBatch();
        } catch (SQLException e) {
            // The batch failed: the row that is broken has to be found, so that the sink can be
            // told that it will never land.
            if (batch != null) {
                try {
                    // the transaction may be aborted (PostgreSQL): it has to be usable again
                    // before the rows are written one by one
                    conn.rollback(batch);
                } catch (SQLException ignored) {
                    // the transaction is rolled back by the caller anyway
                }
            }
            throw locate(conn, sql, pending, e);
        }
    }

    /**
     * Writes the rows when the statement of the dialect cannot name its conflict target.
     *
     * <p>MySQL has no conflict target in its upsert: {@code ON DUPLICATE KEY UPDATE} looks at
     * every unique key of the table, and it overwrites the row it conflicts with. The rows that
     * are in the destination are updated and the new ones are inserted, so that a row that
     * breaks another unique key fails the way it fails on the databases whose upsert names its
     * conflict target (PostgreSQL and the standard SQL).
     *
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param table   the table of the destination
     * @param pending the rows to write
     * @param plan    the plan of the rows
     * @throws Exception when the rows cannot be written
     */
    private void flushSplit(Connection conn, String schema, String table, List<Action> pending, WritePlan plan)
            throws Exception {
        String qualified = dialect.qualifiedName(schema, table);
        String update = dialect.updateSql(qualified, plan.columnNames(), plan.keyColumns);
        String insert = dialect.insertSql(qualified, plan.columnNames());
        if (options.errorSkip()) {
            // the rows are written one by one: the row that fails is skipped
            for (Action action : pending) {
                Savepoint savepoint = conn.setSavepoint();
                try {
                    writeSplitRow(conn, qualified, update, insert, plan, action);
                } catch (SQLException e) {
                    conn.rollback(savepoint);
                    if (!SqlErrors.isPermanent(e)) {
                        // the destination is down or busy: the row is not lost, the batch is
                        // written again
                        throw e;
                    }
                    skipRow(action, e);
                } catch (NonRetryableException e) {
                    conn.rollback(savepoint);
                    skipRow(action, e);
                }
            }
            return;
        }
        Savepoint batch = null;
        try {
            batch = conn.setSavepoint();
        } catch (SQLException e) {
            // the driver does not know the savepoints: the batch is written as it is
            LOG.fine("The connection does not support the savepoints: " + e.getMessage());
        }
        try {
            List<Action> missing = updateExisting(conn, update, plan, pending);
            if (!missing.isEmpty()) {
                insertMissing(conn, insert, plan, missing);
            }
        } catch (SQLException e) {
            // The batch failed: the row that is broken has to be found, so that the sink can be
            // told that it will never land.
            if (batch != null) {
                try {
                    // the transaction may be aborted (PostgreSQL): it has to be usable again
                    // before the rows are written one by one
                    conn.rollback(batch);
                } catch (SQLException ignored) {
                    // the transaction is rolled back by the caller anyway
                }
            }
            throw locateSplit(conn, qualified, update, insert, plan, pending, e);
        }
    }

    /**
     * Updates the rows that are in the destination and tells which ones are missing.
     *
     * <p>The number of the rows that the update touched tells whether the row was there: the
     * driver counts the rows it matched (not the rows it changed), so a row that holds the
     * values it is given counts as well.
     *
     * @param conn    the connection to the destination
     * @param sql     the statement that updates a row
     * @param plan    the plan of the rows
     * @param pending the rows to write
     * @return the rows that are not in the destination
     * @throws SQLException when the rows cannot be updated
     */
    private List<Action> updateExisting(Connection conn, String sql, WritePlan plan, List<Action> pending)
            throws SQLException {
        int[] counts;
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            for (Action action : pending) {
                bindRowAndKey(statement, action, plan);
                statement.addBatch();
            }
            counts = statement.executeBatch();
        }
        List<Action> missing = new ArrayList<>();
        for (int i = 0; i < pending.size(); i++) {
            int count = i < counts.length ? counts[i] : Statement.SUCCESS_NO_INFO;
            if (count == 0 || count == Statement.SUCCESS_NO_INFO || count == Statement.EXECUTE_FAILED) {
                // the row is not in the destination (or the driver does not say): it has to be
                // inserted
                missing.add(pending.get(i));
            }
        }
        return missing;
    }

    /**
     * Inserts the rows that are not in the destination.
     *
     * @param conn    the connection to the destination
     * @param sql     the statement that inserts a row
     * @param plan    the plan of the rows
     * @param missing the rows to insert
     * @throws SQLException when the rows cannot be inserted
     */
    private void insertMissing(Connection conn, String sql, WritePlan plan, List<Action> missing) throws SQLException {
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            for (Action action : missing) {
                bindRow(statement, action);
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    /**
     * Writes one row: the row that is in the destination is updated, the new one is inserted.
     *
     * @param conn     the connection to the destination
     * @param qualified the fully qualified name of the table
     * @param update   the statement that updates a row
     * @param insert   the statement that inserts a row
     * @param plan     the plan of the row
     * @param action   the change to write
     * @throws SQLException when the row cannot be written
     */
    private void writeSplitRow(
            Connection conn, String qualified, String update, String insert, WritePlan plan, Action action)
            throws SQLException {
        int count;
        try (PreparedStatement statement = conn.prepareStatement(update)) {
            bindRowAndKey(statement, action, plan);
            count = statement.executeUpdate();
        }
        if (count > 0) {
            // the row was in the destination: it is updated
            return;
        }
        try (PreparedStatement statement = conn.prepareStatement(insert)) {
            bindRow(statement, action);
            statement.executeUpdate();
        } catch (SQLException e) {
            if (SqlErrors.isDuplicateKey(e) && exists(conn, qualified, plan, action)) {
                // The row is in the destination after all: the driver counted the rows it
                // changed, not the rows it matched, so the update of a row that holds the
                // values it is given says zero.
                return;
            }
            throw e;
        }
    }

    /**
     * Whether the row of a change is in the destination.
     *
     * @param conn      the connection to the destination
     * @param qualified the fully qualified name of the table
     * @param plan      the plan of the change
     * @param action    the change
     * @return whether the row is in the destination
     * @throws SQLException when the destination cannot be read
     */
    private boolean exists(Connection conn, String qualified, WritePlan plan, Action action) throws SQLException {
        String sql = dialect.existsSql(qualified, plan.keyColumns);
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            int index = 1;
            for (String key : plan.keyColumns) {
                bindValue(
                        statement,
                        index,
                        key,
                        plan.source(key),
                        plan.target(key),
                        keyValue(action.record, key, plan),
                        action.record);
                index++;
            }
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }

    /**
     * Finds the row that does not fit the destination, when the rows are written one by one.
     *
     * <p>The rows are written one by one, each of them in a savepoint: the row that fails is the
     * one that is broken for good. When every row can be written, the failure was not a row (a
     * deadlock of the batch, a connection that broke), and the failure of the batch is thrown.
     *
     * @param conn      the connection to the destination
     * @param qualified the fully qualified name of the table
     * @param update    the statement that updates a row
     * @param insert    the statement that inserts a row
     * @param plan      the plan of the rows
     * @param pending   the rows to write
     * @param failure   the failure of the batch
     * @return the failure to throw
     */
    private Exception locateSplit(
            Connection conn,
            String qualified,
            String update,
            String insert,
            WritePlan plan,
            List<Action> pending,
            SQLException failure) {
        try {
            for (Action action : pending) {
                Savepoint savepoint;
                try {
                    savepoint = conn.setSavepoint();
                } catch (SQLException e) {
                    // the driver does not know the savepoints: the broken row cannot be found,
                    // the failure of the batch is thrown
                    LOG.fine("The connection does not support the savepoints: " + e.getMessage());
                    return failure;
                }
                try {
                    writeSplitRow(conn, qualified, update, insert, plan, action);
                } catch (SQLException e) {
                    conn.rollback(savepoint);
                    if (SqlErrors.isPermanent(e)) {
                        return new NonRetryableException(
                                action.record, "the change cannot be landed: " + e.getMessage(), e);
                    }
                    // the failure is transient: the whole batch is written again
                    return e;
                } catch (NonRetryableException e) {
                    // The value of the row does not fit the column of the destination: it will
                    // never land, and the sink has to know which change it is.
                    conn.rollback(savepoint);
                    return e;
                }
            }
        } catch (SQLException e) {
            return e;
        }
        // every row could be written on its own: the failure of the batch was not a row
        return failure;
    }

    /**
     * Writes the rows one by one, each of them in a savepoint.
     *
     * <p>This is the policy {@code error-policy=skip}: a row that fails is rolled back to its
     * savepoint and skipped, the other rows are kept. A failure that is transient (the
     * destination is down) is not skipped: the whole batch is retried, because the destination
     * comes back and the rows are not lost.
     *
     * @param conn    the connection to the destination
     * @param sql     the statement that writes the rows
     * @param pending the rows to write
     * @throws Exception when the rows cannot be written
     */
    private void skipBrokenRows(Connection conn, String sql, List<Action> pending) throws Exception {
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            for (Action action : pending) {
                Savepoint savepoint = conn.setSavepoint();
                try {
                    bindRow(statement, action);
                    statement.executeUpdate();
                } catch (SQLException e) {
                    conn.rollback(savepoint);
                    if (!SqlErrors.isPermanent(e)) {
                        // the destination is down or busy: the row is not lost, the batch is
                        // written again
                        throw e;
                    }
                    skipRow(action, e);
                } catch (NonRetryableException e) {
                    // The value of the row does not fit the column of the destination: the row
                    // will never land, and it is skipped like a row that breaks a constraint.
                    conn.rollback(savepoint);
                    skipRow(action, e);
                }
            }
        }
    }

    /**
     * Skips a row that will never land.
     *
     * <p>The row is dropped on purpose, so it is reported to the sink: it is written to the dead
     * letter, so that it is not lost.
     *
     * @param action  the change
     * @param failure the failure of the row
     */
    private void skipRow(Action action, Exception failure) {
        LOG.log(Level.SEVERE, "The row is skipped: " + action.record.summary(), failure);
        // the row is dropped: it is written to the dead letter, so that it is not lost
        skipped.onSkipped(action.record, failure.getMessage());
    }

    /**
     * Finds the row that does not fit the destination.
     *
     * <p>The rows are written one by one, each of them in a savepoint: the row that fails is the
     * one that is broken for good. When every row can be written, the failure was not a row (a
     * deadlock of the batch, a connection that broke), and the failure of the batch is thrown.
     *
     * @param conn    the connection to the destination
     * @param sql     the statement that writes the rows
     * @param pending the rows to write
     * @param failure the failure of the batch
     * @return the failure to throw
     */
    protected Exception locate(Connection conn, String sql, List<Action> pending, SQLException failure) {
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            for (Action action : pending) {
                Savepoint savepoint;
                try {
                    savepoint = conn.setSavepoint();
                } catch (SQLException e) {
                    // the driver does not know the savepoints: the broken row cannot be found,
                    // the failure of the batch is thrown
                    LOG.fine("The connection does not support the savepoints: " + e.getMessage());
                    return failure;
                }
                try {
                    bindRow(statement, action);
                    statement.executeUpdate();
                } catch (SQLException e) {
                    conn.rollback(savepoint);
                    if (SqlErrors.isPermanent(e)) {
                        return new NonRetryableException(
                                action.record, "the change cannot be landed: " + e.getMessage(), e);
                    }
                    // the failure is transient: the whole batch is written again
                    return e;
                } catch (NonRetryableException e) {
                    // The value of the row does not fit the column of the destination: it will
                    // never land, and the sink has to know which change it is.
                    conn.rollback(savepoint);
                    return e;
                }
            }
        } catch (SQLException e) {
            return e;
        }
        // every row could be written on its own: the failure of the batch was not a row
        return failure;
    }

    /**
     * Deletes one row.
     *
     * @param conn   the connection to the destination
     * @param schema the schema of the destination
     * @param table  the table of the destination
     * @param action the change to write
     * @throws SQLException when the row cannot be deleted
     */
    private void deleteRow(Connection conn, String schema, String table, Action action) throws SQLException {
        WritePlan plan = action.plan;
        String sql = dialect.deleteSql(dialect.qualifiedName(schema, table), plan.keyColumns);
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            int index = 1;
            for (String key : plan.keyColumns) {
                bindValue(
                        statement,
                        index,
                        key,
                        plan.source(key),
                        plan.target(key),
                        keyValue(action.record, key, plan),
                        action.record);
                index++;
            }
            statement.executeUpdate();
        }
    }

    /**
     * Binds the values of one row to the parameters of a statement.
     *
     * @param statement the statement
     * @param action    the change to write
     * @throws SQLException when the values cannot be bound
     */
    protected void bindRow(PreparedStatement statement, Action action) throws SQLException {
        Map<String, Object> row = action.record.row();
        int index = 1;
        for (WriteColumn column : action.plan.columns) {
            Object value = column.technicalKey ? action.record.key() : row.get(column.valueKey());
            bindValue(statement, index, column.name, column.source, column.target, value, action.record);
            index++;
        }
    }

    /**
     * Binds the values of one row and the values of its conflict target to the parameters of a
     * statement.
     *
     * <p>It is the binding of the statement that updates a row: the values of the row come
     * first, the values of the conflict target come after them (the {@code WHERE} of the
     * statement).
     *
     * @param statement the statement
     * @param action    the change
     * @param plan      the plan of the change
     * @throws SQLException when the values cannot be bound
     */
    private void bindRowAndKey(PreparedStatement statement, Action action, WritePlan plan) throws SQLException {
        bindRow(statement, action);
        int index = plan.columns.size() + 1;
        for (String key : plan.keyColumns) {
            bindValue(
                    statement,
                    index,
                    key,
                    plan.source(key),
                    plan.target(key),
                    keyValue(action.record, key, plan),
                    action.record);
            index++;
        }
    }

    /**
     * Binds a value to a parameter of a statement.
     *
     * <p>A value that cannot be converted to the type of the column of the destination will never
     * land: the conversion fails in the same way on every attempt. The failure is a permanent
     * one, so that the sink applies its landing policy (it waits for an operator, or it writes
     * the change to the dead letter and goes on with the rest of the batch) instead of retrying
     * the batch for ever.
     *
     * @param statement the statement
     * @param index     the index of the parameter
     * @param column    the name of the column that is written
     * @param source    the schema of the column of the source
     * @param target    the schema of the column of the destination
     * @param value     the value of the row
     * @param record    the change the value belongs to
     * @throws SQLException when the parameter cannot be bound
     */
    private void bindValue(
            PreparedStatement statement,
            int index,
            String column,
            ColumnSchema source,
            ColumnSchema target,
            Object value,
            SinkRecord record)
            throws SQLException {
        try {
            binder.bind(statement, index, source, target, value);
        } catch (ValueConversionException e) {
            // the value does not fit the column of the destination: the change cannot be landed
            throw new NonRetryableException(record, e.getMessage(), e);
        }
    }

    /**
     * The value of a column of the conflict target.
     *
     * @param record the change
     * @param key    the name of the column
     * @param plan   the plan of the change
     * @return the value
     */
    private static Object keyValue(SinkRecord record, String key, WritePlan plan) {
        if (plan.technicalKey) {
            return record.key();
        }
        return record.row().get(key);
    }

    /**
     * Makes sure the table of the destination exists and matches the schema of the source.
     *
     * @param conn   the connection to the destination
     * @param schema the schema of the destination
     * @param table  the table of the destination
     * @param source the schema of the source
     * @return the table of the destination
     * @throws SQLException when the table cannot be read or changed
     */
    protected DestTable ensureTable(Connection conn, String schema, String table, TableSchemaInfo source)
            throws SQLException {
        String key = schema + "." + table;
        DestTable dest = tables.get(key);
        if (dest != null && source.equals(synced.get(key))) {
            // nothing changed since the last synchronization
            return dest;
        }
        dest = DestTable.read(conn, dialect, schema, table);
        if (dest == null) {
            if (!options.autoCreate()) {
                throw new IllegalStateException("The table " + schema + "." + table
                        + " does not exist in the destination and auto-create is off");
            }
            createTable(conn, schema, table, source);
            dest = DestTable.read(conn, dialect, schema, table);
            if (dest == null) {
                throw new IllegalStateException(
                        "The table " + schema + "." + table + " cannot be read after it was created");
            }
        }
        evolution.sync(conn, dest, source);
        syncOwnColumns(conn, dest, source);
        syncKey(conn, dest, source);
        // the columns and the constraints may have changed: the metadata is read again
        DestTable refreshed = DestTable.read(conn, dialect, schema, table);
        if (refreshed != null) {
            dest = refreshed;
        }
        tables.put(key, dest);
        synced.put(key, source);
        return dest;
    }

    /**
     * Makes sure the schema of the destination exists.
     *
     * <p>The schema is the namespace the tables of the destination live in (a database in MySQL, a
     * schema in PostgreSQL). The sink creates it when it is missing, the same way it creates the
     * tables: the DDL of the source names the schema of the destination, and the database
     * refuses the statement when the schema is not there.
     *
     * <p>The schema is <b>not</b> created when it is there already: a database that asks for the
     * right to create a schema before it looks whether the schema is there (PostgreSQL) refuses a
     * schema that exists already when the user has no such right, and the destination would break
     * for a sink that works.
     *
     * @param conn   the connection to the destination
     * @param schema the schema of the destination
     * @throws SQLException when the schema cannot be created
     */
    protected void ensureSchema(Connection conn, String schema) throws SQLException {
        if (schema == null || schema.isEmpty()) {
            // there is no schema: the tables are in the default schema of the connection
            return;
        }
        if (dialect.schemaExists(conn, schema)) {
            return;
        }
        LOG.info("The schema " + schema + " does not exist in the destination, it is created");
        execute(conn, dialect.createSchemaSql(schema));
    }

    /**
     * Creates the table of the destination.
     *
     * @param conn   the connection to the destination
     * @param schema the schema of the destination
     * @param table  the table of the destination
     * @param source the schema of the source
     * @throws SQLException when the table cannot be created
     */
    protected void createTable(Connection conn, String schema, String table, TableSchemaInfo source)
            throws SQLException {
        ensureSchema(conn, schema);
        List<ColumnSchema> columns = new ArrayList<>();
        for (ColumnSchema column : source.columns()) {
            columns.add(column);
        }
        List<String> keys = keyColumns(source);
        if (WritePlanner.isTechnical(keys)) {
            columns.add(WritePlanner.technicalColumn());
        }
        if (options.includeFts() && WritePlanner.canWriteFts(source)) {
            columns.add(WritePlanner.ftsColumn());
        }
        String sql = dialect.createTableSql(dialect.qualifiedName(schema, table), columns, keys);
        LOG.info("The table " + schema + "." + table + " is created: " + sql);
        execute(conn, sql);
    }

    /**
     * Adds the columns the sink needs on its own.
     *
     * <p>They are not part of the schema of the source, so the evolution of the schema does not
     * know them: the technical key column (the conflict target of a table that has no primary
     * key) and the column of the timestamp of the materialization.
     *
     * @param conn   the connection to the destination
     * @param dest   the table of the destination
     * @param source the schema of the source
     * @throws SQLException when a column cannot be added
     */
    private void syncOwnColumns(Connection conn, DestTable dest, TableSchemaInfo source) throws SQLException {
        if (WritePlanner.isTechnical(keyColumns(source)) && dest.column(JdbcSinkOptions.KEY_COLUMN) == null) {
            String sql = dialect.addColumnSql(dest.qualifiedName(), WritePlanner.technicalColumn());
            LOG.info("The technical key column is missing in " + dest.qualifiedName() + ", it is added: " + sql);
            execute(conn, sql);
        }
        if (options.includeFts() && WritePlanner.canWriteFts(source) && dest.column(WritePlanner.FTS_COLUMN) == null) {
            String sql = dialect.addColumnSql(dest.qualifiedName(), WritePlanner.ftsColumn());
            LOG.info("The column " + WritePlanner.FTS_COLUMN + " is missing in " + dest.qualifiedName()
                    + ", it is added: " + sql);
            execute(conn, sql);
        }
    }

    /**
     * Makes the conflict target of the upsert the one of the source.
     *
     * <p>The conflict target has to exist in the destination, otherwise the upsert fails: a table
     * that the sink created on its own (the table of the source existed before the capture
     * started, so its DDL was never published) gets its primary key here.
     *
     * <p>The primary key of the destination is aligned with the one of the source even when the
     * DDL of the source is applied. The DDL of the source comes before the rows it changes in the
     * binlog, so the DDL that would have aligned the constraint has already been applied when a
     * row is written — or it does not exist at all (the table of the destination was made by hand,
     * the DDL was skipped, or it changed something else). Waiting for it is waiting for something
     * that cannot come, and the upsert needs the conflict target now.
     *
     * @param conn   the connection to the destination
     * @param dest   the table of the destination
     * @param source the schema of the source
     * @throws SQLException when the constraint cannot be changed
     */
    protected void syncKey(Connection conn, DestTable dest, TableSchemaInfo source) throws SQLException {
        List<String> keys = keyColumns(source);
        if (WritePlanner.isTechnical(keys)) {
            if (!dest.hasUniqueOn(JdbcSinkOptions.KEY_COLUMN)) {
                // the technical key column is the conflict target of the upsert: it has to be
                // unique, otherwise the row would be written twice
                String sql = dialect.addUniqueSql(
                        dest.qualifiedName(),
                        constraintName(dest, JdbcSinkOptions.KEY_COLUMN),
                        List.of(JdbcSinkOptions.KEY_COLUMN));
                LOG.info("The technical key column of " + dest.qualifiedName() + " is made unique: " + sql);
                execute(conn, sql);
            }
            return;
        }
        if (sameKeys(dest.primaryKeys(), keys)) {
            return;
        }
        if (!hasTheColumns(dest, keys)) {
            // the conflict target is not a column of the destination: the change cannot be
            // written, and the planner says which column is missing
            return;
        }
        if (dest.hasPrimaryKey()) {
            String sql = dialect.dropPrimaryKeySql(dest.qualifiedName());
            LOG.info("The primary key of " + dest.qualifiedName() + " is dropped: " + sql);
            execute(conn, sql);
        }
        String sql = dialect.addPrimaryKeySql(dest.qualifiedName(), keys);
        LOG.info("The primary key of " + dest.qualifiedName() + " is " + keys + ": " + sql);
        execute(conn, sql);
    }

    /**
     * Applies the DDL of the source to the destination.
     *
     * <p>A DDL that the destination cannot understand (a statement of MySQL that cannot be
     * translated into the DDL of a PostgreSQL) is broken for good: the failure is permanent, so
     * the policy of the landing of the sink applies (the change waits for an operator, or it goes
     * to the dead letter and the rest of the batch lands). The policy of the DDL
     * ({@code ddl-policy=skip}) skips it as well, and the DDL is then written to the dead letter,
     * so that it is not lost.
     *
     * <p>A DDL that <b>fails for good</b> (the statement is wrong, the destination refuses it) is
     * broken for good too: it is not written again and again, the policy of the landing of the
     * sink decides what happens to it.
     *
     * <p>A DDL that <b>was applied already</b> is not a failure: the batch it belongs to is
     * written again when the destination was down, and a statement that creates something cannot
     * be applied twice. The intent of the DDL is fulfilled, so the sink goes on.
     *
     * @param conn   the connection to the destination
     * @param record the DDL
     * @param group  the group of the DDL
     * @throws SQLException when the DDL fails and the policy is {@code fail}
     */
    protected void applyDdl(Connection conn, SinkRecord record, Group group) throws SQLException {
        if (!options.applyDdl()) {
            LOG.info("The DDL is not applied (apply-ddl is off): " + record.ddl());
            return;
        }
        if (record.table() == null || record.table().isEmpty()) {
            // A DDL that names no table does not change the structure of a table: it is not
            // applied to the destination. It used to be applied as it was, so that a
            // CREATE USER of the source created a user of the destination. The schema of the
            // destination is created by the sink itself (see ensureSchema), so the DDL of a
            // database is not needed either.
            LOG.info("The DDL does not name a table, it is not applied: " + record.ddl());
            return;
        }
        if (DdlRewriter.isRename(record.ddl())) {
            // The rename is applied table by table: the table of the new name may be in the
            // destination already (the rows of the new name were landed before the rename was
            // read), and the tables have to be reconciled.
            applyRename(conn, record, group);
            return;
        }
        List<String> statements;
        try {
            statements = ddlStatements(record.ddl(), record, group.schema, group.table);
        } catch (UntranslatableDdlException e) {
            if (!options.ddlSkip()) {
                throw new NonRetryableException(record, e.getMessage(), e);
            }
            LOG.log(Level.SEVERE, "The DDL is skipped: " + e.getMessage(), e);
            // the DDL is dropped: it is written to the dead letter, so that it is not lost
            skipped.onSkipped(record, e.getMessage());
            return;
        }
        applyStatements(conn, record, group, statements);
    }

    /**
     * Executes the statements of a DDL.
     *
     * @param conn      the connection to the destination
     * @param record    the DDL
     * @param group     the group of the DDL
     * @param statements the statements to execute
     * @throws SQLException when the DDL fails and the policy is {@code fail}
     */
    private void applyStatements(Connection conn, SinkRecord record, Group group, List<String> statements)
            throws SQLException {
        for (String sql : statements) {
            if (sql == null || sql.isBlank()) {
                continue;
            }
            try {
                // The schema of the destination has to be there before the DDL is applied: the
                // statement names the schema of the destination, and the database refuses it
                // when the schema is not there.
                ensureSchema(conn, group.schema);
                LOG.info("The DDL is applied: " + sql);
                execute(conn, sql);
            } catch (SQLException e) {
                if (SqlErrors.isAlreadyApplied(e)) {
                    if (DdlRewriter.isRename(record.ddl())) {
                        // A rename that fails because the table of the new name is there is not a
                        // DDL that was applied already: the tables of the destination are not the
                        // ones of the source, and the operator has to see it.
                        LOG.log(Level.SEVERE, "The rename was not applied: " + sql, e);
                        continue;
                    }
                    // The DDL was applied by an earlier attempt of the same batch: a statement
                    // that creates something cannot be applied twice, so the failure of the
                    // second attempt means that the DDL was applied, not that it was not.
                    LOG.info("The DDL is applied already: " + sql);
                    continue;
                }
                if (!options.ddlSkip()) {
                    if (SqlErrors.isPermanent(e)) {
                        // The DDL is broken for good: writing it again would fail again, so
                        // the policy of the landing decides what happens to it.
                        throw new NonRetryableException(record, "the DDL cannot be applied: " + e.getMessage(), e);
                    }
                    throw e;
                }
                LOG.log(Level.SEVERE, "The DDL is skipped: " + sql, e);
                // the DDL is dropped: it is written to the dead letter, so that it is not lost
                skipped.onSkipped(record, e.getMessage());
            }
        }
    }

    /**
     * Applies a rename of the source to the destination.
     *
     * <p>The tables of the destination are reconciled first: the rows of the new name travel on
     * the topic of the new name, and the rename on the topic of the old one, so the sink reads
     * them in any order. The table of the new name may therefore be in the destination before the
     * rename is read (see {@link TableRenamer}).
     *
     * <p>The names of the tables of the destination are the names of the source with the mapping
     * of the destination (the schema, the prefix and the suffix).
     *
     * @param conn   the connection to the destination
     * @param record the DDL
     * @param group  the group of the DDL
     * @throws SQLException when the DDL fails and the policy is {@code fail}
     */
    protected void applyRename(Connection conn, SinkRecord record, Group group) throws SQLException {
        List<RenamePair> pairs = DdlRewriter.renamePairs(record.ddl());
        if (pairs.isEmpty()) {
            // The names of the tables cannot be read: the statement is applied as it is.
            LOG.warning("The names of the tables of the rename cannot be read, the statement is applied as it is: "
                    + record.ddl());
            applyStatements(conn, record, group, List.of(record.ddl()));
            return;
        }
        List<RenamePair> renames = new ArrayList<>();
        for (RenamePair pair : pairs) {
            renames.add(new RenamePair(options.tableName(pair.oldTable()), options.tableName(pair.newTable())));
        }
        List<RenamePair> pending = renamer.reconcile(conn, group.schema, renames);
        // The metadata of the tables of the rename is not valid any more: the names of the
        // tables changed, and the table of the new name may hold the rows of the old one.
        for (RenamePair pair : renames) {
            forget(group.schema, pair.oldTable());
            forget(group.schema, pair.newTable());
        }
        if (pending.isEmpty()) {
            // every table of the rename was reconciled: there is nothing to execute
            return;
        }
        List<String> statements = dialect.renameTableSql(group.schema, pending);
        applyStatements(conn, record, group, statements);
    }

    /**
     * The statements that apply a DDL of the source to the destination.
     *
     * <p>One DDL of the source can need more than one statement (a table with an index, for
     * instance), so the DDL is translated into a list of statements.
     *
     * @param ddl        the statement of the source
     * @param record     the DDL
     * @param schema     the schema of the destination
     * @param table      the table of the destination
     * @return the statements to execute, empty when there is nothing to do
     */
    protected List<String> ddlStatements(String ddl, SinkRecord record, String schema, String table) {
        String sql = rewriteDdl(ddl, record, schema, table);
        if (sql == null || sql.isBlank()) {
            return List.of();
        }
        return List.of(sql);
    }

    /**
     * Rewrites the name of the table of a DDL, so that it names the table of the destination.
     *
     * @param ddl        the statement of the source
     * @param record     the DDL
     * @param schema     the schema of the destination
     * @param table      the table of the destination
     * @return the statement, rewritten
     */
    protected String rewriteDdl(String ddl, SinkRecord record, String schema, String table) {
        if (DdlRewriter.isRename(ddl)) {
            // A rename may name several tables at a time (RENAME TABLE a TO b, c TO d): every
            // name it names is rewritten, the old ones and the new ones. Only the first one
            // used to be rewritten, so the destination renamed a table that was not there, and
            // the rows of the other tables landed in a table that did not exist.
            if (DdlRewriter.renamePairs(ddl).isEmpty()) {
                LOG.warning("The names of the tables of the rename cannot be read, the statement is applied as it is: "
                        + ddl);
                return ddl;
            }
            return DdlRewriter.rewriteRename(dialect, ddl, schema, options::tableName);
        }
        return DdlRewriter.rewrite(dialect, ddl, record.database(), record.table(), schema, table);
    }

    /**
     * The schema of the source of a change.
     *
     * <p>It is the schema of the {@code cdc.schema} header; a message of a capture that does not
     * publish the header (an older version) falls back to the types that the values suggest.
     *
     * @param record the change
     * @return the schema of the source, never {@code null}
     */
    protected TableSchemaInfo schemaOf(SinkRecord record) {
        TableSchemaInfo schema = record.schema();
        if (schema != null && !schema.isEmpty()) {
            return schema;
        }
        return infer(record.row());
    }

    /**
     * Derives a schema out of the values of a row.
     *
     * <p>It is the fallback for the messages that carry no {@code cdc.schema} header: the types
     * are guessed out of the Java types of the values, so the table of the destination is built
     * out of texts and numbers. The primary key is not known either, so the technical key column
     * is used.
     *
     * @param row the row of the change
     * @return the schema
     */
    public static TableSchemaInfo infer(Map<String, Object> row) {
        List<ColumnSchema> columns = new ArrayList<>();
        if (row != null) {
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                String name = entry.getKey();
                if (RowConstants.SYNC_TS.equals(name)) {
                    continue;
                }
                columns.add(new ColumnSchema(name, family(entry.getValue()), 0, 0, 0, 0, true, false, false));
            }
        }
        return new TableSchemaInfo(columns, List.of());
    }

    /**
     * The type family a value suggests.
     *
     * @param value the value
     * @return the family
     */
    private static String family(Object value) {
        if (value == null) {
            return ColumnSchema.TEXT;
        }
        if (value instanceof Boolean) {
            return ColumnSchema.TINYINT;
        }
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return ColumnSchema.INT;
        }
        if (value instanceof Long || value instanceof java.math.BigInteger) {
            return ColumnSchema.BIGINT;
        }
        if (value instanceof java.math.BigDecimal) {
            return ColumnSchema.DECIMAL;
        }
        if (value instanceof Float) {
            return ColumnSchema.FLOAT;
        }
        if (value instanceof Double) {
            return ColumnSchema.DOUBLE;
        }
        if (value instanceof byte[]) {
            return ColumnSchema.BLOB;
        }
        return ColumnSchema.TEXT;
    }

    /**
     * The columns the conflict target of the upsert is made of.
     *
     * @param source the schema of the source
     * @return the names of the columns
     */
    protected List<String> keyColumns(TableSchemaInfo source) {
        return planner.keyColumns(source);
    }

    /**
     * Builds the plan of a change: the columns that are written and the conflict target.
     *
     * <p>A change whose conflict target does not exist in the destination will never land: the
     * failure is permanent, and the policy of the landing of the sink applies (the change waits
     * for an operator, or it goes to the dead letter and the rest of the batch lands).
     *
     * @param record the change
     * @param source the schema of the source
     * @param dest   the table of the destination
     * @return the plan
     */
    protected WritePlan plan(SinkRecord record, TableSchemaInfo source, DestTable dest) {
        try {
            WritePlan plan = planner.plan(record, source, dest);
            if (!dialect.addressesConflictTarget() && dest.hasUniqueOtherThan(plan.keyColumns)) {
                // The statement of the dialect cannot name its conflict target (MySQL): it
                // overwrites the row it conflicts with, whatever the unique key is. The rows
                // that are in the destination are updated and the new ones are inserted, so that
                // a row that breaks another unique key fails instead of overwriting a row of
                // the destination.
                return new WritePlan(plan.columns, plan.keyColumns, plan.technicalKey, true);
            }
            return plan;
        } catch (IllegalStateException e) {
            // the conflict target does not exist in the destination: the change cannot be landed
            throw new NonRetryableException(record, e.getMessage(), e);
        }
    }

    /**
     * Groups the records of a batch by the table of the destination.
     *
     * <p><b>The order of the binlog is kept</b>: the records of a table that follow each other
     * are in the same group, and a group is written before the next one. A batch that goes from
     * one table to another and back is therefore cut into as many groups as there are changes of
     * table, and the changes are written in the order of the binlog.
     *
     * <p>It has to be that way: a transaction of the source may touch several tables, and the
     * order of its changes is a part of it. A change that inserts a row that refers to a row of
     * another table is only legal when the row it refers to is written first, and the order of
     * the binlog is the only thing that says which one comes first. A group that held every
     * change of a table would write the changes of the tables in the order of their first
     * appearance, and a transaction that is legal in the source would fail in the destination
     * with a constraint that is broken.
     *
     * @param records the records of the batch
     * @param options the options of the landing
     * @return the groups, in the order of the batch
     */
    static List<Group> group(List<SinkRecord> records, JdbcSinkOptions options) {
        List<Group> groups = new ArrayList<>();
        Group current = null;
        String key = null;
        for (SinkRecord record : records) {
            String schema = options.schemaOr(record.database());
            String table = options.tableName(record.table());
            String name = schema + "." + table;
            if (current == null || !name.equals(key)) {
                // the table of the destination changed: the records that wait are written
                // before the ones of the new table, so that the order of the binlog is kept
                current = new Group(schema, table);
                groups.add(current);
                key = name;
            }
            current.records.add(record);
        }
        return groups;
    }

    /**
     * Forgets the metadata of a table, e.g. after a DDL that changed it.
     *
     * @param group the group of the table
     */
    private void forget(Group group) {
        forget(group.schema, group.table);
    }

    /**
     * Forgets the metadata of a table, e.g. after a DDL that changed it.
     *
     * @param schema the schema of the destination
     * @param table  the name of the table
     */
    private void forget(String schema, String table) {
        String key = schema + "." + table;
        tables.remove(key);
        synced.remove(key);
    }

    /**
     * Forgets the metadata of every table, e.g. after a transaction that was rolled back.
     */
    private void forgetAll() {
        tables.clear();
        synced.clear();
    }

    /**
     * @return the connection to the destination, opened again when it is broken
     * @throws SQLException when the destination cannot be reached
     */
    protected Connection connection() throws SQLException {
        Connection conn = this.connection;
        if (conn == null || conn.isClosed() || !conn.isValid(2)) {
            LOG.warning("The connection to the destination is broken, it is opened again");
            // The connection that is broken is closed before it is replaced: it still holds a
            // socket (a file descriptor), and dropping it without closing it leaks one on every
            // restart of the destination and on every network hiccup.
            closeQuietly(conn);
            this.connection = null;
            this.connection = connect(options);
            tables.clear();
            synced.clear();
        }
        return this.connection;
    }

    /**
     * Closes a connection that is not used any more.
     *
     * <p>A connection that cannot be closed does not stop the new one from being opened: the
     * reason why the connection is replaced is that it does not work any more.
     *
     * @param conn the connection, may be {@code null}
     */
    private static void closeQuietly(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            conn.close();
        } catch (SQLException e) {
            LOG.log(Level.FINE, "the broken connection to the destination cannot be closed: " + e.getMessage());
        }
    }

    /**
     * Executes a statement of the DDL.
     *
     * @param conn the connection to the destination
     * @param sql  the statement
     * @throws SQLException when the statement fails
     */
    protected static void execute(Connection conn, String sql) throws SQLException {
        try (Statement statement = conn.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "The statement failed: " + sql, e);
            throw e;
        }
    }

    /**
     * Rolls the transaction back.
     *
     * @param conn the connection to the destination
     */
    private static void rollback(Connection conn) {
        try {
            conn.rollback();
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "The transaction cannot be rolled back", e);
        }
    }

    /**
     * Restores the mode of the connection.
     *
     * @param conn       the connection to the destination
     * @param autoCommit the mode before the batch
     */
    private static void restore(Connection conn, boolean autoCommit) {
        try {
            conn.setAutoCommit(autoCommit);
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "The mode of the connection cannot be restored", e);
        }
    }

    /**
     * Whether two lists of columns are the same.
     *
     * @param left  the first list
     * @param right the second list
     * @return whether the lists hold the same columns
     */
    private static boolean sameKeys(List<String> left, List<String> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            if (!left.get(i).equalsIgnoreCase(right.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the table of the destination has every column of the conflict target.
     *
     * @param dest the table of the destination
     * @param keys the columns of the conflict target
     * @return whether the columns are there
     */
    private static boolean hasTheColumns(DestTable dest, List<String> keys) {
        for (String key : keys) {
            if (dest.column(key) == null) {
                return false;
            }
        }
        return true;
    }

    /**
     * The name of the constraint of the technical key column.
     *
     * @param dest   the table of the destination
     * @param column the column of the constraint
     * @return the name of the constraint
     */
    private static String constraintName(DestTable dest, String column) {
        String name = ("uk_" + dest.table() + "_" + column).toLowerCase(Locale.ROOT);
        return name.length() > 60 ? name.substring(0, 60) : name;
    }

    @Override
    public void close() throws Exception {
        Connection conn = connection;
        connection = null;
        if (conn != null && !conn.isClosed()) {
            conn.close();
        }
    }

    /**
     * The records of one table of the destination that follow each other.
     *
     * <p>A table can be in several groups of a batch: a group is a run of consecutive records of
     * the same table, so that the order of the binlog is kept.
     */
    protected static final class Group {

        protected final String schema;

        protected final String table;

        protected final List<SinkRecord> records = new ArrayList<>();

        Group(String schema, String table) {
            this.schema = schema;
            this.table = table;
        }
    }

    /**
     * One change to write, with the plan of the columns it is written to.
     */
    protected static final class Action {

        /**
         * The change.
         */
        public final SinkRecord record;

        /**
         * The plan of the columns the change is written to.
         */
        public final WritePlan plan;

        Action(SinkRecord record, WritePlan plan) {
            this.record = record;
            this.plan = plan;
        }
    }
}
