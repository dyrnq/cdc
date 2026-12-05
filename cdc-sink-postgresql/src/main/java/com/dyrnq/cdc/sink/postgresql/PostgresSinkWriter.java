package com.dyrnq.cdc.sink.postgresql;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;
import com.dyrnq.cdc.sink.jdbc.JdbcDialect;
import com.dyrnq.cdc.sink.jdbc.JdbcSinkOptions;
import com.dyrnq.cdc.sink.jdbc.JdbcSinkWriter;
import com.dyrnq.cdc.sink.jdbc.PostgresDialect;
import com.dyrnq.cdc.sink.jdbc.UntranslatableDdlException;
import com.dyrnq.cdc.sink.jdbc.ValueConversionException;
import com.dyrnq.cdc.sink.jdbc.WriteColumn;
import com.dyrnq.cdc.sink.jdbc.WritePlan;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SkippedRecordHandler;

/**
 * The landing of the changes into a PostgreSQL.
 *
 * <p>It is the specialized version of the generic JDBC landing ({@link JdbcSinkWriter}): it does
 * the same work (the table of the destination is created out of the schema of the source, the
 * rows are written with an upsert by the primary key, the schema of the destination follows the
 * schema of the source), but:
 *
 * <ul>
 *     <li>the rows are read with {@code COPY} when there are enough of them (see
 *         {@link CopyWriter});</li>
 *     <li>the DDL of MySQL is translated into the DDL of PostgreSQL (see
 *         {@link MysqlDdlTranslator}).</li>
 * </ul>
 *
 * <p>The translation of the DDL is only used when the option {@code apply-ddl} is on: the sink
 * creates the table of the destination out of the schema of the source anyway, so the DDL is only
 * needed for the changes the schema does not carry (an index, a constraint, a comment).
 */
public class PostgresSinkWriter extends JdbcSinkWriter {

    private static final Logger LOG = Logger.getLogger(PostgresSinkWriter.class.getName());

    /**
     * The options of the specialization.
     */
    protected final PostgresSinkOptions pgOptions;

    /**
     * The number of the temporary tables that were created: their names have to be different, a
     * temporary table lives until the end of the transaction.
     */
    private int stagingCounter;

    /**
     * Creates the landing.
     *
     * @param context the context of the landing
     * @throws Exception when the options are wrong or the destination cannot be reached
     */
    public PostgresSinkWriter(SinkContext context) throws Exception {
        this(PostgresSinkOptions.from(context.options()), context.skipped());
    }

    /**
     * Creates the landing.
     *
     * @param options the options of the landing
     * @throws Exception when the options are wrong or the destination cannot be reached
     */
    protected PostgresSinkWriter(PostgresSinkOptions options) throws Exception {
        this(options, null);
    }

    /**
     * Creates the landing.
     *
     * @param options the options of the landing
     * @param skipped the report of the changes that are skipped, {@code null} when there is none
     * @throws Exception when the options are wrong or the destination cannot be reached
     */
    protected PostgresSinkWriter(PostgresSinkOptions options, SkippedRecordHandler skipped) throws Exception {
        super(options.jdbc(), skipped);
        this.pgOptions = options;
        LOG.info("The PostgreSQL landing is ready: " + options.describe());
    }

    /**
     * The dialect of the destination.
     *
     * <p>The module is the landing into a PostgreSQL, so the dialect is the one of PostgreSQL -
     * the generic detection is used anyway, but the fast path needs the dialect of PostgreSQL.
     *
     * @param connection the connection to the destination
     * @param options    the options of the landing
     * @return the dialect
     * @throws SQLException when the destination cannot be reached
     */
    @Override
    protected JdbcDialect detectDialect(Connection connection, JdbcSinkOptions options) throws SQLException {
        return new PostgresDialect();
    }

    @Override
    protected void flush(Connection conn, String schema, String table, List<Action> pending) throws Exception {
        if (!pgOptions.copy() || options.errorSkip() || pending.size() < pgOptions.copyThreshold()) {
            // the rows are written one by one: the policy of the errors needs the savepoints
            super.flush(conn, schema, table, pending);
            return;
        }
        copy(conn, schema, table, pending);
    }

    /**
     * Writes the rows with {@code COPY}.
     *
     * <p>The rows are copied into a temporary table and moved to the destination with an upsert:
     * {@code COPY} cannot do an upsert by itself.
     *
     * <p>When the copy fails, the rows are written one by one, so that the row that does not fit
     * the destination is found (the same way as the generic landing does).
     *
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param table   the table of the destination
     * @param pending the rows to write
     * @throws Exception when the rows cannot be written
     */
    private void copy(Connection conn, String schema, String table, List<Action> pending) throws Exception {
        WritePlan plan = pending.get(0).plan;
        String qualified = dialect.qualifiedName(schema, table);
        String staging = "cdc_staging_" + (++stagingCounter);
        List<String> columns = new ArrayList<>();
        List<SinkRecord> records = new ArrayList<>();
        for (String column : plan.columnNames()) {
            columns.add(dialect.quote(column));
        }
        for (Action action : pending) {
            records.add(action.record);
        }
        String data = text(plan.columns, records);
        LOG.info("The rows are read with COPY: " + records.size() + " rows in " + staging);
        Savepoint batch = null;
        try {
            batch = conn.setSavepoint();
        } catch (SQLException e) {
            // the driver does not know the savepoints: the batch is written as it is
            LOG.fine("The connection does not support the savepoints: " + e.getMessage());
        }
        try {
            execute(conn, "CREATE TEMP TABLE " + staging + " (LIKE " + qualified + ") ON COMMIT DROP");
            long copied = CopyWriter.copy(conn, staging, columns, data);
            if (copied != records.size()) {
                throw new SQLException(
                        "Only " + copied + " rows of " + records.size() + " were copied into " + staging);
            }
            execute(conn, insertSql(qualified, staging, plan));
        } catch (SQLException e) {
            if (batch != null) {
                try {
                    // the transaction may be aborted (PostgreSQL): it has to be usable again
                    // before the rows are written one by one
                    conn.rollback(batch);
                } catch (SQLException ignored) {
                    // the transaction is rolled back by the caller anyway
                }
            }
            // the row that does not fit the destination has to be found
            String sql = dialect.upsertSql(qualified, plan.columnNames(), plan.keyColumns);
            throw locate(conn, sql, pending, e);
        }
    }

    /**
     * Renders the rows of a batch in the text format of {@code COPY}.
     *
     * <p>The rows are rendered one by one, so that the row whose value does not fit the column of
     * the destination is known: the change it carries is the one that cannot be landed.
     *
     * @param columns the columns that are written
     * @param records the changes, in the order of the binlog
     * @return the text that is given to {@code COPY}
     * @throws NonRetryableException when a value of a row does not fit the column of the
     *                               destination
     */
    private String text(List<WriteColumn> columns, List<SinkRecord> records) {
        StringBuilder sb = new StringBuilder();
        for (SinkRecord record : records) {
            try {
                CopyWriter.appendRow(sb, columns, record);
            } catch (ValueConversionException e) {
                // The value of the row does not fit the column of the destination: the change
                // will never land, and the sink has to know which change it is.
                throw new NonRetryableException(record, e.getMessage(), e);
            }
        }
        return sb.toString();
    }

    /**
     * The statement that moves the rows of the temporary table to the destination.
     *
     * @param qualified the fully qualified name of the table of the destination
     * @param staging   the temporary table
     * @param plan      the plan of the change
     * @return the statement
     */
    private String insertSql(String qualified, String staging, WritePlan plan) {
        StringBuilder columns = new StringBuilder();
        for (String column : plan.columnNames()) {
            if (columns.length() > 0) {
                columns.append(", ");
            }
            columns.append(dialect.quote(column));
        }
        StringBuilder sb = new StringBuilder();
        sb.append("INSERT INTO ")
                .append(qualified)
                .append(" (")
                .append(columns)
                .append(") SELECT ")
                .append(columns)
                .append(" FROM ")
                .append(staging)
                .append(" ON CONFLICT (");
        boolean first = true;
        for (String key : plan.keyColumns) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(dialect.quote(key));
        }
        sb.append(") DO UPDATE SET ");
        first = true;
        for (String column : plan.columnNames()) {
            if (plan.keyColumns.contains(column)) {
                // the conflict target cannot be updated
                continue;
            }
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(dialect.quote(column)).append(" = EXCLUDED.").append(dialect.quote(column));
        }
        if (first) {
            String key = plan.keyColumns.get(0);
            sb.append(dialect.quote(key)).append(" = EXCLUDED.").append(dialect.quote(key));
        }
        return sb.toString();
    }

    /**
     * The statements that apply a DDL of the source to the destination.
     *
     * <p>A statement of MySQL that the translation does not know is <b>refused</b>: it is not
     * applied as it is. The syntax of MySQL is not the syntax of PostgreSQL, so the statement
     * would be refused by the destination with an error that says nothing about the real cause
     * (a syntax error), and the sink could not tell it from a transient failure: the batch
     * would be retried for ever.
     *
     * @param ddl    the statement of the source
     * @param record the DDL
     * @param schema the schema of the destination
     * @param table  the table of the destination
     * @return the statements to execute
     * @throws UntranslatableDdlException when the statement cannot be translated
     */
    @Override
    protected List<String> ddlStatements(String ddl, SinkRecord record, String schema, String table) {
        if (ddl == null || ddl.isBlank()) {
            // there is no statement to apply: a DDL change that carries no text is not a failure
            return List.of();
        }
        List<String> translated = MysqlDdlTranslator.translate(ddl, record.database(), record.table(), schema, table);
        if (translated == null) {
            throw new UntranslatableDdlException("The DDL of the source cannot be translated into the DDL of"
                    + " PostgreSQL, so it cannot be applied to the destination: " + ddl);
        }
        return translated;
    }
}
