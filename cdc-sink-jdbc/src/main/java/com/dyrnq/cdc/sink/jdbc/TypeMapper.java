package com.dyrnq.cdc.sink.jdbc;

import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The mapping of a type family of the source to the type of the destination.
 *
 * <p>The source decides the family (the capture normalizes the type of MySQL to one of the
 * constants of {@link ColumnSchema}), the destination decides the SQL type: that is how a MySQL
 * {@code DATETIME} can land in a PostgreSQL {@code TIMESTAMP} and in a MySQL {@code DATETIME(3)}
 * without the sinks knowing anything about the type names of the source.
 *
 * <p>Every implementation of this interface is the type mapper of one dialect.
 */
public interface TypeMapper {

    /**
     * The SQL type of a column.
     *
     * @param column the schema of the column
     * @return the type, as it is written in the DDL of the destination
     */
    String typeOf(ColumnSchema column);

    /**
     * Builds a parameterized type ({@code VARCHAR(64)}).
     *
     * @param base     the name of the type
     * @param length   the declared length, 0 when there is none
     * @param fallback the length to use when the column does not declare one
     * @return the type
     */
    static String sized(String base, int length, int fallback) {
        return base + "(" + (length > 0 ? length : fallback) + ")";
    }

    /**
     * Builds a parameterized type with a precision and a scale ({@code DECIMAL(10,2)}).
     *
     * @param base      the name of the type
     * @param precision the declared precision, 0 when there is none
     * @param scale     the declared scale, 0 when there is none
     * @param fallbackPrecision the precision to use when the column does not declare one
     * @param fallbackScale     the scale to use when the column does not declare one
     * @return the type
     */
    static String precise(String base, int precision, int scale, int fallbackPrecision, int fallbackScale) {
        int p = precision > 0 ? precision : fallbackPrecision;
        int s = scale > 0 ? scale : fallbackScale;
        if (s > p) {
            s = p;
        }
        return base + "(" + p + "," + s + ")";
    }

    /**
     * Builds a type with the fractional seconds of a temporal column ({@code TIMESTAMP(3)}).
     *
     * @param base the name of the type
     * @param fsp  the fractional seconds, 0 when there are none
     * @return the type
     */
    static String temporal(String base, int fsp) {
        return fsp > 0 ? base + "(" + fsp + ")" : base;
    }
}
