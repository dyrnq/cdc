package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.List;

/**
 * Column metadata (from the JDBC {@code DatabaseMetaData}).
 *
 * <p>The binlog carries the column names only when the source runs with
 * {@code binlog_row_metadata=FULL}, and never their declaration: the JDBC types, the length, the
 * precision and the scale always come from the JDBC metadata.
 */
public class ColumnMeta {

    /**
     * Column name.
     */
    private String name;

    /**
     * Column ordinal (1 based, matching the JDBC ORDINAL_POSITION).
     */
    private int ordinal;

    /**
     * JDBC type ({@link java.sql.Types}).
     */
    private int jdbcType;

    /**
     * Type name reported by JDBC, such as {@code BIGINT UNSIGNED} or {@code enum('a','b')}.
     */
    private String typeName;

    /**
     * Whether the column is unsigned.
     */
    private boolean unsigned;

    /**
     * Whether the column is binary (BINARY / VARBINARY / BLOB).
     */
    private boolean binary;

    /**
     * The charset of the column as MySQL names it ({@code utf8mb4}, {@code gbk}, ...); empty
     * when the column has no charset (a number, a date) or when the source does not say.
     *
     * <p>The bytes of a text column are the bytes of that charset, so the text is decoded with
     * it (see {@link MySqlCharsets}).
     */
    private String charset = "";

    /**
     * Candidate values of ENUM / SET, in definition order.
     */
    private List<String> enumValues = new ArrayList<>();

    /**
     * Kind of the enum type.
     */
    private Kind kind = Kind.NONE;

    /**
     * Primary key ordinal (0 means not a primary key; with a multi-column primary key it increases by KEY_SEQ).
     */
    private int pkOrdinal;

    /**
     * The full type definition of the column, as {@code information_schema} reports it:
     * {@code varchar(64)}, {@code decimal(10,2)}, {@code int(11) unsigned}.
     */
    private String columnType = "";

    /**
     * Declared length of the column (the length of a {@code VARCHAR}, 0 when there is none).
     */
    private int length;

    /**
     * Declared precision of the column (the precision of a {@code DECIMAL}, 0 when there is none).
     */
    private int precision;

    /**
     * Declared scale of the column (the scale of a {@code DECIMAL}, 0 when there is none).
     */
    private int scale;

    /**
     * Fractional seconds of a temporal column (0 when there is none).
     */
    private int fsp;

    /**
     * Whether the column accepts nulls.
     */
    private boolean nullable = true;

    /**
     * Kind of an enum column.
     */
    public enum Kind {
        /**
         * Ordinary column.
         */
        NONE,
        /**
         * ENUM column; in the binlog it is a 1 based index into the candidate values.
         */
        ENUM,
        /**
         * SET column; in the binlog it is a bit mask.
         */
        SET
    }

    /**
     * Creates an empty column definition.
     */
    public ColumnMeta() {}

    /**
     * Creates a copy of another column definition.
     *
     * <p>The copy is used when the schema of a table is rebuilt from the binlog: the types of the
     * column are the ones of the source, but the name, the order, the signedness, the nullability
     * and the primary key are the ones of the position of the binlog.
     *
     * @param other the column definition to copy
     */
    public ColumnMeta(ColumnMeta other) {
        this.name = other.name;
        this.ordinal = other.ordinal;
        this.jdbcType = other.jdbcType;
        this.typeName = other.typeName;
        this.unsigned = other.unsigned;
        this.binary = other.binary;
        this.charset = other.charset;
        this.enumValues = new ArrayList<>(other.enumValues);
        this.kind = other.kind;
        this.pkOrdinal = other.pkOrdinal;
        this.columnType = other.columnType;
        this.length = other.length;
        this.precision = other.precision;
        this.scale = other.scale;
        this.fsp = other.fsp;
        this.nullable = other.nullable;
    }

    /**
     * @return column name
     */
    public String getName() {
        return name;
    }

    /**
     * @param name column name
     */
    public void setName(String name) {
        this.name = name;
    }

    /**
     * @return column ordinal (1 based)
     */
    public int getOrdinal() {
        return ordinal;
    }

    /**
     * @param ordinal column ordinal (1 based)
     */
    public void setOrdinal(int ordinal) {
        this.ordinal = ordinal;
    }

    /**
     * @return JDBC type
     */
    public int getJdbcType() {
        return jdbcType;
    }

    /**
     * @param jdbcType JDBC type
     */
    public void setJdbcType(int jdbcType) {
        this.jdbcType = jdbcType;
    }

    /**
     * @return type name reported by JDBC
     */
    public String getTypeName() {
        return typeName;
    }

    /**
     * @param typeName type name reported by JDBC
     */
    public void setTypeName(String typeName) {
        this.typeName = typeName;
    }

    /**
     * @return whether the column is unsigned
     */
    public boolean isUnsigned() {
        return unsigned;
    }

    /**
     * @param unsigned whether the column is unsigned
     */
    public void setUnsigned(boolean unsigned) {
        this.unsigned = unsigned;
    }

    /**
     * @return whether the column is binary
     */
    public boolean isBinary() {
        return binary;
    }

    /**
     * @param binary whether the column is binary
     */
    public void setBinary(boolean binary) {
        this.binary = binary;
    }

    /**
     * @return the charset of the column as MySQL names it, empty when it has none
     */
    public String getCharset() {
        return charset;
    }

    /**
     * @param charset the charset of the column as MySQL names it ({@code utf8mb4}, {@code gbk},
     *                ...); empty when the column has no charset
     */
    public void setCharset(String charset) {
        this.charset = charset == null ? "" : charset;
    }

    /**
     * @return candidate values of ENUM / SET, in definition order
     */
    public List<String> getEnumValues() {
        return enumValues;
    }

    /**
     * @param enumValues candidate values of ENUM / SET
     */
    public void setEnumValues(List<String> enumValues) {
        this.enumValues = enumValues;
    }

    /**
     * @return kind of the enum type
     */
    public Kind getKind() {
        return kind;
    }

    /**
     * @param kind kind of the enum type
     */
    public void setKind(Kind kind) {
        this.kind = kind;
    }

    /**
     * @return primary key ordinal
     */
    public int getPkOrdinal() {
        return pkOrdinal;
    }

    /**
     * @param pkOrdinal primary key ordinal
     */
    public void setPkOrdinal(int pkOrdinal) {
        this.pkOrdinal = pkOrdinal;
    }

    /**
     * @return whether this is a primary key column
     */
    public boolean isPrimaryKey() {
        return pkOrdinal > 0;
    }

    /**
     * @return the full type definition of the column, as {@code information_schema} reports it
     */
    public String getColumnType() {
        return columnType;
    }

    /**
     * @param columnType the full type definition of the column
     */
    public void setColumnType(String columnType) {
        this.columnType = columnType == null ? "" : columnType;
    }

    /**
     * @return the declared length of the column
     */
    public int getLength() {
        return length;
    }

    /**
     * @param length the declared length of the column
     */
    public void setLength(int length) {
        this.length = Math.max(0, length);
    }

    /**
     * @return the declared precision of the column
     */
    public int getPrecision() {
        return precision;
    }

    /**
     * @param precision the declared precision of the column
     */
    public void setPrecision(int precision) {
        this.precision = Math.max(0, precision);
    }

    /**
     * @return the declared scale of the column
     */
    public int getScale() {
        return scale;
    }

    /**
     * @param scale the declared scale of the column
     */
    public void setScale(int scale) {
        this.scale = Math.max(0, scale);
    }

    /**
     * @return the fractional seconds of a temporal column
     */
    public int getFsp() {
        return fsp;
    }

    /**
     * @param fsp the fractional seconds of a temporal column
     */
    public void setFsp(int fsp) {
        this.fsp = Math.max(0, fsp);
    }

    /**
     * @return whether the column accepts nulls
     */
    public boolean isNullable() {
        return nullable;
    }

    /**
     * @param nullable whether the column accepts nulls
     */
    public void setNullable(boolean nullable) {
        this.nullable = nullable;
    }
}
