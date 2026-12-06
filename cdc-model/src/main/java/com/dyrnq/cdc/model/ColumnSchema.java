package com.dyrnq.cdc.model;

/**
 * The schema of one column, as it is carried by the {@code cdc.schema} header.
 *
 * <p>The message body only carries the <b>values</b> of a row (the format of the body is
 * fixed), so the types are lost on the way to the sink: a {@code DATE}
 * arrives as the string {@code "2024-01-15"}, a {@code BLOB} as a base64 string. This class
 * carries the type of the column next to the values, the way the schema of a Kafka Connect
 * record does it.
 *
 * <p>The {@link #type()} is a <b>normalized type family</b> (one of the constants of this
 * class), not the raw type name of the source: the source (MySQL) decides the family, the
 * sinks map it to the type of their destination. The size of the type (the length of a
 * {@code VARCHAR}, the precision and the scale of a {@code DECIMAL}, the fractional seconds of
 * a {@code DATETIME}) is carried in the dedicated fields; a zero means "not declared".
 */
public record ColumnSchema(
        String name,
        String type,
        int length,
        int precision,
        int scale,
        int fsp,
        boolean nullable,
        boolean primaryKey,
        boolean unsigned) {

    /**
     * A 1 byte integer.
     */
    public static final String TINYINT = "TINYINT";

    /**
     * A 2 byte integer.
     */
    public static final String SMALLINT = "SMALLINT";

    /**
     * A 4 byte integer.
     */
    public static final String INT = "INT";

    /**
     * An 8 byte integer.
     */
    public static final String BIGINT = "BIGINT";

    /**
     * An exact decimal.
     */
    public static final String DECIMAL = "DECIMAL";

    /**
     * A single precision floating point number.
     */
    public static final String FLOAT = "FLOAT";

    /**
     * A double precision floating point number.
     */
    public static final String DOUBLE = "DOUBLE";

    /**
     * A fixed length text.
     */
    public static final String CHAR = "CHAR";

    /**
     * A variable length text.
     */
    public static final String VARCHAR = "VARCHAR";

    /**
     * A long text.
     */
    public static final String TEXT = "TEXT";

    /**
     * A binary large object (also the binary types and the bit sets).
     */
    public static final String BLOB = "BLOB";

    /**
     * A date.
     */
    public static final String DATE = "DATE";

    /**
     * A date and a time of the day (the timestamps of the source are rendered in UTC).
     */
    public static final String DATETIME = "DATETIME";

    /**
     * A time of the day (it can be negative and longer than a day).
     */
    public static final String TIME = "TIME";

    /**
     * A year.
     */
    public static final String YEAR = "YEAR";

    /**
     * A JSON document (the source renders it as base64, like the other binary types).
     */
    public static final String JSON = "JSON";

    /**
     * An enumeration (the value is the label, not the index of the binlog).
     */
    public static final String ENUM = "ENUM";

    /**
     * A set of enumeration values (the value is the comma separated list of the labels).
     */
    public static final String SET = "SET";

    /**
     * A bit set (the value is the base64 of the bytes of the bit set).
     */
    public static final String BIT = "BIT";

    /**
     * A geometry (the value is the base64 of the bytes of the geometry).
     */
    public static final String GEOMETRY = "GEOMETRY";

    /**
     * A boolean.
     *
     * <p>MySQL has no boolean: a {@code TINYINT(1)} holds 0 or 1. The family belongs to the
     * <b>destination</b> (a PostgreSQL boolean, for instance): it tells the sink that the column
     * takes a boolean and not a number.
     */
    public static final String BOOLEAN = "BOOLEAN";

    /**
     * A type the source does not know; the sinks treat it as text.
     */
    public static final String UNKNOWN = "UNKNOWN";

    public ColumnSchema {
        name = name == null ? "" : name;
        type = type == null || type.isBlank() ? UNKNOWN : type.trim().toUpperCase(java.util.Locale.ROOT);
        length = Math.max(0, length);
        precision = Math.max(0, precision);
        scale = Math.max(0, scale);
        fsp = Math.max(0, fsp);
    }

    /**
     * @param name   the column name
     * @param type   the normalized type family
     * @param nullable whether the column accepts nulls
     * @param primaryKey whether the column is part of the primary key
     * @return the schema of the column
     */
    public static ColumnSchema of(String name, String type, boolean nullable, boolean primaryKey) {
        return new ColumnSchema(name, type, 0, 0, 0, 0, nullable, primaryKey, false);
    }

    /**
     * Whether the value of the column is carried as a base64 string.
     *
     * @return whether the column is binary
     */
    public boolean isBinary() {
        return BLOB.equals(type) || BIT.equals(type) || GEOMETRY.equals(type);
    }

    /**
     * Whether the value of the column is a point in time.
     *
     * @return whether the column is temporal
     */
    public boolean isTemporal() {
        return DATE.equals(type) || DATETIME.equals(type) || TIME.equals(type);
    }
}
