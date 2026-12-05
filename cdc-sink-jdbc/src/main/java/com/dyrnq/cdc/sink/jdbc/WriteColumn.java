package com.dyrnq.cdc.sink.jdbc;

import com.dyrnq.cdc.model.ColumnSchema;

/**
 * One column that is written to the destination.
 *
 * <p>It carries the schema of the column of the <b>source</b> (the way the capture rendered the
 * value) and the schema of the column of the <b>destination</b> (the way the value has to be
 * bound): the destination decides how the value is bound, the source decides how it is written.
 */
public final class WriteColumn {

    /**
     * The name of the column of the destination.
     */
    public final String name;

    /**
     * The schema of the column of the source, {@code null} when there is none.
     */
    public final ColumnSchema source;

    /**
     * The schema of the column of the destination, {@code null} when the destination does not have
     * such a column.
     */
    public final ColumnSchema target;

    /**
     * Whether the value is the key of the message (the technical key column).
     */
    public final boolean technicalKey;

    /**
     * The key of the row that holds the value, {@code null} when the value is under the name of
     * the column.
     *
     * <p>The two names differ for the column of the timestamp of the materialization: the value
     * is under the technical name of the protocol, the column of the destination keeps the name
     * it always had.
     */
    public final String valueKey;

    /**
     * @param name        the name of the column
     * @param source      the schema of the column of the source
     * @param target      the schema of the column of the destination
     * @param technicalKey whether the value is the key of the message
     */
    public WriteColumn(String name, ColumnSchema source, ColumnSchema target, boolean technicalKey) {
        this(name, source, target, technicalKey, null);
    }

    /**
     * @param name        the name of the column
     * @param source      the schema of the column of the source
     * @param target      the schema of the column of the destination
     * @param technicalKey whether the value is the key of the message
     * @param valueKey    the key of the row that holds the value, {@code null} when the value is
     *                    under the name of the column
     */
    public WriteColumn(String name, ColumnSchema source, ColumnSchema target, boolean technicalKey, String valueKey) {
        this.name = name;
        this.source = source;
        this.target = target;
        this.technicalKey = technicalKey;
        this.valueKey = valueKey;
    }

    /**
     * @return the key of the row that holds the value
     */
    public String valueKey() {
        return valueKey == null ? name : valueKey;
    }
}
