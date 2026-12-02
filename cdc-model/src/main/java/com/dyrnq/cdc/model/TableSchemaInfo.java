package com.dyrnq.cdc.model;

import java.util.Collections;
import java.util.List;

/**
 * The schema of a table, as it is carried by the {@code cdc.schema} header.
 *
 * <p>It is the piece of metadata the message body cannot carry: the columns with their types
 * and the primary key. A sink that knows it can create the table of the destination with the
 * right types and can address a row by its primary key (by the <b>names</b> of the
 * columns, not only by their position in the row).
 *
 * @param columns     the columns, in the column order of the source table
 * @param primaryKeys the names of the primary key columns, in the order of the key; empty when
 *                    the source table has no primary key
 */
public record TableSchemaInfo(List<ColumnSchema> columns, List<String> primaryKeys) {

    public TableSchemaInfo {
        columns = columns == null ? List.of() : Collections.unmodifiableList(List.copyOf(columns));
        primaryKeys = primaryKeys == null ? List.of() : Collections.unmodifiableList(List.copyOf(primaryKeys));
    }

    /**
     * @return the schema of a table without any column
     */
    public static TableSchemaInfo empty() {
        return new TableSchemaInfo(List.of(), List.of());
    }

    /**
     * Whether the schema carries nothing at all.
     *
     * @return whether the schema is empty
     */
    public boolean isEmpty() {
        return columns.isEmpty();
    }

    /**
     * Looks a column up by its name.
     *
     * @param name the column name
     * @return the schema of the column, {@code null} when the table has no such column
     */
    public ColumnSchema column(String name) {
        if (name == null) {
            return null;
        }
        for (ColumnSchema column : columns) {
            if (column.name().equals(name)) {
                return column;
            }
        }
        return null;
    }

    /**
     * Whether the table has a primary key.
     *
     * @return whether there is a primary key
     */
    public boolean hasPrimaryKey() {
        return !primaryKeys.isEmpty();
    }
}
