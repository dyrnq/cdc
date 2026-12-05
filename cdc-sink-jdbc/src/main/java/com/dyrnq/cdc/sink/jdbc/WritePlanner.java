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

    /**
     * The name of the column of the destination that holds the timestamp of the materialization.
     *
     * <p>The name is the one the option {@code include-f-ts} has always used. The value comes
     * from the technical name of the protocol ({@code __cdc_f_ts}), so that a column of the source
     * can be named {@code f_ts} without taking the place of the timestamp.
     */
    public static final String FTS_COLUMN = "f_ts";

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
        if (options.includeFts() && canWriteFts(source)) {
            ColumnSchema target = dest.column(FTS_COLUMN);
            if (target != null) {
                columns.add(new WriteColumn(FTS_COLUMN, ftsValue(), target, false, RowConstants.SYNC_TS));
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
     * Whether the timestamp of the materialization can be written to the destination.
     *
     * <p>The column of the destination that holds it is named {@code f_ts}: when the source has a
     * column of that name, that column is the one that is written (it holds the value of the
     * source), and the timestamp of the materialization is not written. The same goes for the
     * technical name of the value: when the source has a column named {@code __cdc_f_ts}, the
     * value under that name is the value of that column and not the timestamp.
     *
     * @param source the schema of the source
     * @return whether the timestamp can be written
     */
    public static boolean canWriteFts(TableSchemaInfo source) {
        if (source == null) {
            return true;
        }
        return source.column(FTS_COLUMN) == null && source.column(RowConstants.SYNC_TS) == null;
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
     * The schema of the column of the destination that holds the timestamp of the materialization.
     *
     * @return the schema of the column
     */
    public static ColumnSchema ftsColumn() {
        return new ColumnSchema(FTS_COLUMN, ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false);
    }

    /**
     * The schema of the timestamp of the materialization, the way the capture renders it.
     *
     * @return the schema of the value
     */
    public static ColumnSchema ftsValue() {
        return new ColumnSchema(RowConstants.SYNC_TS, ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false);
    }

    /**
     * The length of the technical key column: the key of a message is the encoded values of the
     * primary key, so it has to be a text that can be indexed.
     */
    public static final int KEY_LENGTH = 512;
}
