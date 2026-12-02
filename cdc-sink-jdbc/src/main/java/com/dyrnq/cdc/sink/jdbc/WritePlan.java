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
     * @param columns     the columns that are written
     * @param keyColumns  the columns of the conflict target
     * @param technicalKey whether the conflict target is the technical key column
     */
    public WritePlan(List<WriteColumn> columns, List<String> keyColumns, boolean technicalKey) {
        this.columns = List.copyOf(columns);
        this.keyColumns = List.copyOf(keyColumns);
        this.technicalKey = technicalKey;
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
