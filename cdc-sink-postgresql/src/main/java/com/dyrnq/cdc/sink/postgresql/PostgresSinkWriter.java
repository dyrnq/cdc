package com.dyrnq.cdc.sink.postgresql;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;
import com.dyrnq.cdc.sink.jdbc.JdbcDialect;
import com.dyrnq.cdc.sink.jdbc.JdbcSinkOptions;
import com.dyrnq.cdc.sink.jdbc.JdbcSinkWriter;
import com.dyrnq.cdc.sink.jdbc.PostgresDialect;
import com.dyrnq.cdc.sink.jdbc.WritePlan;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;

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
        this(PostgresSinkOptions.from(context.options()));
    }

    /**
     * Creates the landing.
     *
     * @param options the options of the landing
     * @throws Exception when the options are wrong or the destination cannot be reached
     */
    protected PostgresSinkWriter(PostgresSinkOptions options) throws Exception {
        super(options.jdbc());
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
    protected void flush(Connection conn, String schema, String table, List<Action> pending) throws SQLException {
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
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param table   the table of the destination
     * @param pending the rows to write
     * @throws SQLException when the rows cannot be written
     */
    private void copy(Connection conn, String schema, String table, List<Action> pending) throws SQLException {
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
        String data = CopyWriter.text(plan.columns, records);
        LOG.info("The rows are read with COPY: " + records.size() + " rows in " + staging);
        execute(conn, "CREATE TEMP TABLE " + staging + " (LIKE " + qualified + ") ON COMMIT DROP");
        long copied = CopyWriter.copy(conn, staging, columns, data);
        if (copied != records.size()) {
            throw new SQLException("Only " + copied + " rows of " + records.size() + " were copied into " + staging);
        }
        execute(conn, insertSql(qualified, staging, plan));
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

    @Override
    protected List<String> ddlStatements(String ddl, SinkRecord record, String schema, String table) {
        List<String> translated = MysqlDdlTranslator.translate(ddl, record.database(), record.table(), schema, table);
        if (translated == null) {
            // the statement is not a DDL of MySQL: it is applied as it is
            return super.ddlStatements(ddl, record, schema, table);
        }
        return translated;
    }
}
