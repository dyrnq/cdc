package com.dyrnq.cdc.sink.jdbc;

import java.util.ArrayList;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.RowConstants;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * The planner of a change: it decides which columns of the destination are written and which
 * columns are the conflict target of the upsert.
 *
 * <p>The rules are the ones of the Debezium JDBC sink:
 *
 * <ul>
 *     <li>the conflict target is the primary key of the source; the option {@code key-columns}
 *         overrules it;</li>
 *     <li>a source table without a primary key falls back to the technical key column
 *         ({@code __cdc_key}), which holds the key of the message;</li>
 *     <li>the column of the timestamp of the materialization ({@code f_ts}) is not written, unless
 *         the option {@code include-f-ts} is on;</li>
 *     <li>a column the destination does not have is not written (the evolution of the schema adds
 *         it, unless it is turned off).</li>
 * </ul>
 */
public class WritePlanner {

    private final JdbcSinkOptions options;

    /**
     * @param options the options of the landing
     */
    public WritePlanner(JdbcSinkOptions options) {
        this.options = options;
    }

    /**
     * Builds the plan of a change.
     *
     * @param record the change
     * @param source the schema of the source
     * @param dest   the table of the destination
     * @return the plan
     * @throws IllegalStateException when the conflict target does not exist in the destination
     */
    public WritePlan plan(SinkRecord record, TableSchemaInfo source, DestTable dest) {
        List<WriteColumn> columns = new ArrayList<>();
        for (ColumnSchema column : source.columns()) {
            if (RowConstants.SYNC_TS.equals(column.name())) {
                continue;
            }
            ColumnSchema target = dest.column(column.name());
            if (target == null) {
                // the destination does not have the column (the evolution of the schema is off):
                // the value is not written
                continue;
            }
            columns.add(new WriteColumn(column.name(), column, target, false));
        }
        List<String> keys = keyColumns(source);
        boolean technical = isTechnical(keys);
        if (technical) {
            ColumnSchema target = dest.column(JdbcSinkOptions.KEY_COLUMN);
            if (target == null) {
                throw new IllegalStateException("The technical key column " + JdbcSinkOptions.KEY_COLUMN
                        + " does not exist in " + dest.qualifiedName());
            }
            columns.add(new WriteColumn(JdbcSinkOptions.KEY_COLUMN, technicalColumn(), target, true));
        }
        if (options.includeFts()) {
            ColumnSchema target = dest.column(RowConstants.SYNC_TS);
            if (target != null) {
                columns.add(new WriteColumn(RowConstants.SYNC_TS, ftsColumn(), target, false));
            }
        }
        for (String key : keys) {
            if (dest.column(key) == null) {
                throw new IllegalStateException("The conflict target of " + dest.qualifiedName() + " is " + keys
                        + ", but the column " + key + " does not exist in the destination");
            }
        }
        return new WritePlan(columns, keys, technical);
    }

    /**
     * The columns the conflict target of the upsert is made of.
     *
     * @param source the schema of the source
     * @return the names of the columns
     */
    public List<String> keyColumns(TableSchemaInfo source) {
        if (!options.keyColumns().isEmpty()) {
            return options.keyColumns();
        }
        if (source != null && source.hasPrimaryKey()) {
            return source.primaryKeys();
        }
        // the source table has no primary key: the technical key column takes its place
        return List.of(JdbcSinkOptions.KEY_COLUMN);
    }

    /**
     * Whether the conflict target is the technical key column.
     *
     * @param keys the columns of the conflict target
     * @return whether the technical key column is used
     */
    public static boolean isTechnical(List<String> keys) {
        return keys.size() == 1 && JdbcSinkOptions.KEY_COLUMN.equals(keys.get(0));
    }

    /**
     * The schema of the technical key column.
     *
     * @return the schema of the column
     */
    public static ColumnSchema technicalColumn() {
        return new ColumnSchema(
                JdbcSinkOptions.KEY_COLUMN, ColumnSchema.VARCHAR, WritePlanner.KEY_LENGTH, 0, 0, 0, false, true, false);
    }

    /**
     * The schema of the column of the timestamp of the materialization.
     *
     * @return the schema of the column
     */
    public static ColumnSchema ftsColumn() {
        return new ColumnSchema(RowConstants.SYNC_TS, ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false);
    }

    /**
     * The length of the technical key column: the key of a message is the values of the primary
     * key joined with {@code |}, so it has to be a text that can be indexed.
     */
    public static final int KEY_LENGTH = 512;
}
