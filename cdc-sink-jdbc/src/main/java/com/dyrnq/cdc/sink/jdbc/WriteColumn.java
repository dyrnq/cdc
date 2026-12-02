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
     * The name of the column.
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
     * @param name        the name of the column
     * @param source      the schema of the column of the source
     * @param target      the schema of the column of the destination
     * @param technicalKey whether the value is the key of the message
     */
    public WriteColumn(String name, ColumnSchema source, ColumnSchema target, boolean technicalKey) {
        this.name = name;
        this.source = source;
        this.target = target;
        this.technicalKey = technicalKey;
    }
}
