package com.dyrnq.cdc.sink.jdbc;

import java.util.ArrayList;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The plan of a change: the columns that are written and the conflict target of the upsert.
 *
 * <p>The rows that share a plan can be written with one statement, so the plan also carries a
 * {@link #signature()}: the rows of a batch whose signature is the same are batched together.
 */
public final class WritePlan {

    /**
     * The columns that are written, in the order of the parameters of the statement.
     */
    public final List<WriteColumn> columns;

    /**
     * The columns of the conflict target of the upsert.
     */
    public final List<String> keyColumns;

    /**
     * Whether the conflict target is the technical key column.
     */
    public final boolean technicalKey;

    /**
     * Whether the rows that are not in the destination have to be inserted apart.
     *
     * <p>The statement of the dialect cannot name its conflict target (MySQL), so it overwrites
     * the row it conflicts with, whatever the unique key is. When the table has a unique key the
     * conflict target does not cover, the rows that are in the destination are updated and the
     * new ones are inserted, so that a row that breaks that unique key fails instead of
     * overwriting a row of the destination.
     */
    public final boolean splitInsert;

    /**
     * @param columns     the columns that are written
     * @param keyColumns  the columns of the conflict target
     * @param technicalKey whether the conflict target is the technical key column
     */
    public WritePlan(List<WriteColumn> columns, List<String> keyColumns, boolean technicalKey) {
        this(columns, keyColumns, technicalKey, false);
    }

    /**
     * @param columns     the columns that are written
     * @param keyColumns  the columns of the conflict target
     * @param technicalKey whether the conflict target is the technical key column
     * @param splitInsert  whether the rows that are not in the destination are inserted apart
     */
    public WritePlan(List<WriteColumn> columns, List<String> keyColumns, boolean technicalKey, boolean splitInsert) {
        this.columns = List.copyOf(columns);
        this.keyColumns = List.copyOf(keyColumns);
        this.technicalKey = technicalKey;
        this.splitInsert = splitInsert;
    }

    /**
     * @return the names of the columns that are written, in the order of the parameters
     */
    public List<String> columnNames() {
        List<String> names = new ArrayList<>(columns.size());
        for (WriteColumn column : columns) {
            names.add(column.name);
        }
        return names;
    }

    /**
     * @param name the name of a column
     * @return the schema of the column of the source, {@code null} when there is none
     */
    public ColumnSchema source(String name) {
        for (WriteColumn column : columns) {
            if (column.name.equalsIgnoreCase(name)) {
                return column.source;
            }
        }
        return null;
    }

    /**
     * @param name the name of a column
     * @return the schema of the column of the destination, {@code null} when there is none
     */
    public ColumnSchema target(String name) {
        for (WriteColumn column : columns) {
            if (column.name.equalsIgnoreCase(name)) {
                return column.target;
            }
        }
        return null;
    }

    /**
     * @return the signature of the plan: the rows that share it can be written with one statement
     */
    public String signature() {
        StringBuilder sb = new StringBuilder();
        for (WriteColumn column : columns) {
            sb.append(column.name).append('|');
        }
        sb.append('#');
        for (String key : keyColumns) {
            sb.append(key).append('|');
        }
        return sb.toString();
    }
}
