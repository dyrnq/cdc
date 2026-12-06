package com.dyrnq.cdc.mysql;

import java.sql.Types;
import java.util.List;
import java.util.Locale;
import java.util.function.IntFunction;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;

/**
 * The definition of a column of a position, built out of the <b>binlog</b> alone.
 *
 * <p>The JDBC metadata only knows the schema of the table <i>now</i>: a column that the source
 * dropped after the position of an event is not in it any more, and its declaration is not in the
 * binlog either. What the binlog <b>does</b> carry is enough to decode the column:
 * <ul>
 *     <li>the type of every column (the TABLE_MAP event);</li>
 *     <li>the size of the strings, the precision and the scale of the decimals, the fractional
 *     seconds of the temporal types (the metadata of the column of the TABLE_MAP event);</li>
 *     <li>the names, the signedness, the nullability, the primary key and the candidate values of
 *     the enums (when the source runs with {@code binlog_row_metadata=FULL}).</li>
 * </ul>
 *
 * <p>So the schema of a position can be rebuilt even when the source dropped a column after it:
 * the rows of that window are decoded and published instead of being dropped (dropping them loses
 * the data - the offset moves past them).
 *
 * <p>What the binlog does <b>not</b> carry is the declaration of the column: the type of a string
 * is its maximum byte length (not its length in characters) and the type of a decimal is its
 * precision and its scale (not the way it was written). The values are the same, the declaration
 * is an approximation - and it is only used when the source does not know the column any more.
 */
public final class BinlogColumnTypes {

    /**
     * The id of the charset of the binary columns ({@code binary} in MySQL).
     */
    private static final int BINARY_CHARSET = 63;

    private BinlogColumnTypes() {}

    /**
     * Builds the definition of a column of a position out of the binlog.
     *
     * @param tableMap the TABLE_MAP event of the position
     * @param index    the index of the column
     * @param metadata the metadata of the position (the names, the charsets, the candidate values of
     *                 the enums); it may be {@code null} when the source does not send it
     * @return the definition of the column (an empty one when the binlog does not know the type)
     */
    public static ColumnMeta from(TableMapEventData tableMap, int index, TableMapEventMetadata metadata) {
        return from(tableMap, index, metadata, null);
    }

    /**
     * Builds the definition of a column of a position out of the binlog.
     *
     * @param tableMap  the TABLE_MAP event of the position
     * @param index     the index of the column
     * @param metadata  the metadata of the position (the names, the charsets, the candidate values of
     *                  the enums); it may be {@code null} when the source does not send it
     * @param charsetOf the name of the charset of a collation id of the source; {@code null} when
     *                  the source cannot be asked, and then the charset of the column is unknown
     *                  (the text is decoded as UTF-8)
     * @return the definition of the column (an empty one when the binlog does not know the type)
     */
    public static ColumnMeta from(
            TableMapEventData tableMap, int index, TableMapEventMetadata metadata, IntFunction<String> charsetOf) {
        ColumnMeta column = new ColumnMeta();
        byte[] types = tableMap == null ? null : tableMap.getColumnTypes();
        if (types == null || index < 0 || index >= types.length) {
            return column;
        }
        ColumnType type = ColumnType.byCode(types[index] & 0xFF);
        if (type == null) {
            // an unknown type: the column keeps the unknown family, the value is still decoded
            // (the binlog knows the layout of the value)
            return column;
        }
        int[] metas = tableMap.getColumnMetadata();
        int meta = metas != null && index < metas.length ? metas[index] : 0;

        column.setTypeName(typeName(type));
        column.setJdbcType(jdbcType(type));
        column.setBinary(binary(type, metadata, charsetIndex(types, index)));
        column.setCharset(charset(type, metadata, charsetIndex(types, index), charsetOf));
        applyKind(column, type, metadata, types, index);
        applySize(column, type, meta);
        return column;
    }

    /**
     * The name of the charset of a column.
     *
     * <p>The binlog carries the <b>collation id</b> of the column, not the name of its charset,
     * so the source is asked which charset that collation belongs to. A column that has no
     * charset (a number, a date) has none here either.
     *
     * @param type         the type of the column in the binlog
     * @param metadata     the metadata of the position
     * @param charsetIndex the index of the column in the list of the charsets
     * @param charsetOf    the name of the charset of a collation id of the source; {@code null}
     *                     when the source cannot be asked
     * @return the name of the charset of the column, empty when it has none or when it is unknown
     */
    private static String charset(
            ColumnType type, TableMapEventMetadata metadata, int charsetIndex, IntFunction<String> charsetOf) {
        if (charsetOf == null || metadata == null || !hasCharset(type)) {
            return "";
        }
        List<Integer> charsets = metadata.getColumnCharsets();
        if (charsets == null || charsetIndex < 0 || charsetIndex >= charsets.size()) {
            return "";
        }
        Integer charset = charsets.get(charsetIndex);
        if (charset == null) {
            return "";
        }
        String name = charsetOf.apply(charset.intValue());
        return name == null ? "" : name;
    }

    /**
     * The name of the MySQL type of a column.
     *
     * <p>It is the name that the family of the column is derived from (see
     * {@link ColumnTypes#family(ColumnMeta)}), so it has to be the name MySQL uses.
     *
     * @param type the type of the column in the binlog
     * @return the name of the type
     */
    private static String typeName(ColumnType type) {
        switch (type) {
            case TINY:
                return "TINYINT";
            case SHORT:
                return "SMALLINT";
            case INT24:
                return "MEDIUMINT";
            case LONG:
                return "INT";
            case LONGLONG:
                return "BIGINT";
            case FLOAT:
                return "FLOAT";
            case DOUBLE:
                return "DOUBLE";
            case DECIMAL:
            case NEWDECIMAL:
                return "DECIMAL";
            case BIT:
                return "BIT";
            case TIMESTAMP:
            case TIMESTAMP_V2:
                return "TIMESTAMP";
            case DATETIME:
            case DATETIME_V2:
                return "DATETIME";
            case TIME:
            case TIME_V2:
                return "TIME";
            case DATE:
            case NEWDATE:
                return "DATE";
            case YEAR:
                return "YEAR";
            case VARCHAR:
            case VAR_STRING:
                return "VARCHAR";
            case STRING:
                return "CHAR";
            case ENUM:
                return "ENUM";
            case SET:
                return "SET";
            case TINY_BLOB:
                return "TINYBLOB";
            case MEDIUM_BLOB:
                return "MEDIUMBLOB";
            case LONG_BLOB:
                return "LONGBLOB";
            case BLOB:
                return "BLOB";
            case JSON:
                return "JSON";
            case GEOMETRY:
                return "GEOMETRY";
            case VECTOR:
                return "VECTOR";
            case NULL:
                return "NULL";
            default:
                return "UNKNOWN";
        }
    }

    /**
     * The JDBC type of a column.
     *
     * <p>It is the type the JDBC reports for that MySQL type, so that a column that is rebuilt out
     * of the binlog is handled like a column that was read from the source.
     *
     * @param type the type of the column in the binlog
     * @return the JDBC type
     */
    private static int jdbcType(ColumnType type) {
        switch (type) {
            case TINY:
                return Types.TINYINT;
            case SHORT:
                return Types.SMALLINT;
            case INT24:
            case LONG:
                return Types.INTEGER;
            case LONGLONG:
                return Types.BIGINT;
            case FLOAT:
                return Types.FLOAT;
            case DOUBLE:
                return Types.DOUBLE;
            case DECIMAL:
            case NEWDECIMAL:
                return Types.DECIMAL;
            case BIT:
                return Types.BIT;
            case TIMESTAMP:
            case TIMESTAMP_V2:
            case DATETIME:
            case DATETIME_V2:
                return Types.TIMESTAMP;
            case TIME:
            case TIME_V2:
                return Types.TIME;
            case DATE:
            case NEWDATE:
            case YEAR:
                return Types.DATE;
            case VARCHAR:
            case VAR_STRING:
                return Types.VARCHAR;
            case STRING:
            case ENUM:
            case SET:
                return Types.CHAR;
            case TINY_BLOB:
            case MEDIUM_BLOB:
            case LONG_BLOB:
            case BLOB:
                return Types.LONGVARBINARY;
            case JSON:
                return Types.LONGVARCHAR;
            case GEOMETRY:
                return Types.BINARY;
            case VECTOR:
                return Types.OTHER;
            case NULL:
                return Types.NULL;
            default:
                return Types.OTHER;
        }
    }

    /**
     * Whether the values of a column are binary.
     *
     * <p>The binlog does not carry the type of the column, but it carries the charset of every
     * column: the binary charset (the id 63) is the one of the binary types. The binary columns
     * are rendered as base64 (see {@link ValueConverter}), the other ones as text.
     *
     * <p>The BIT columns are binary as well: the contract renders them as base64, and the columns
     * that the JDBC knows are marked the same way (see
     * {@code TableSchemaCache.isBinaryType(Types.BIT)}), so that a column that is rebuilt out of
     * the binlog is rendered like the one that is read from the source.
     *
     * @param type         the type of the column in the binlog
     * @param metadata     the metadata of the position
     * @param charsetIndex the index of the column in the list of the charsets
     * @return whether the values of the column are binary
     */
    private static boolean binary(ColumnType type, TableMapEventMetadata metadata, int charsetIndex) {
        switch (type) {
            case TINY_BLOB:
            case MEDIUM_BLOB:
            case LONG_BLOB:
            case BLOB:
            case GEOMETRY:
            case BIT:
                return true;
            case VECTOR:
                // The VECTOR type of MySQL 9 holds the bytes of the floats of the vector: the
                // values are binary, and the contract renders them as base64.
                return true;
            default:
                break;
        }
        if (metadata == null) {
            return false;
        }
        List<Integer> charsets = metadata.getColumnCharsets();
        if (charsets == null || charsetIndex < 0 || charsetIndex >= charsets.size()) {
            return false;
        }
        Integer charset = charsets.get(charsetIndex);
        return charset != null && charset.intValue() == BINARY_CHARSET;
    }

    /**
     * The index of a column in the list of the charsets.
     *
     * <p>The binlog does not carry the charset of every column in one list: the list holds the
     * charsets of the columns that <b>have</b> one (the strings and the blobs), in the order of
     * the columns. The columns that have no charset (the numbers, the dates) are not in it, so
     * the index of a column is the number of the columns that have a charset before it.
     *
     * @param types the types of every column of the position
     * @param index the index of the column
     * @return the index of the column in the list of the charsets
     */
    private static int charsetIndex(byte[] types, int index) {
        int ordinal = 0;
        for (int i = 0; i < index && i < types.length; i++) {
            if (hasCharset(ColumnType.byCode(types[i] & 0xFF))) {
                ordinal++;
            }
        }
        return ordinal;
    }

    /**
     * Whether a type of the binlog has a charset.
     *
     * @param type the type of a column in the binlog
     * @return whether the column of that type has a charset
     */
    private static boolean hasCharset(ColumnType type) {
        switch (type) {
            case VARCHAR:
            case VAR_STRING:
            case STRING:
            case TINY_BLOB:
            case MEDIUM_BLOB:
            case LONG_BLOB:
            case BLOB:
                return true;
            default:
                return false;
        }
    }

    /**
     * Fills in the kind of a column and the candidate values of an ENUM / SET.
     *
     * <p>The values of an ENUM are an index into the candidate values in the binlog, so they are
     * needed to render the value. The source sends them with the rest of the metadata.
     *
     * @param column   the definition of the column
     * @param type     the type of the column in the binlog
     * @param metadata the metadata of the position
     * @param types    the types of every column of the position
     * @param index    the index of the column
     */
    private static void applyKind(
            ColumnMeta column, ColumnType type, TableMapEventMetadata metadata, byte[] types, int index) {
        if (type == ColumnType.ENUM) {
            column.setKind(ColumnMeta.Kind.ENUM);
            column.setEnumValues(
                    values(metadata == null ? null : metadata.getEnumStrValues(), kindIndex(types, index, type)));
        } else if (type == ColumnType.SET) {
            column.setKind(ColumnMeta.Kind.SET);
            column.setEnumValues(
                    values(metadata == null ? null : metadata.getSetStrValues(), kindIndex(types, index, type)));
        }
    }

    /**
     * The index of a column in the list of the candidate values of its kind.
     *
     * <p>The binlog carries the candidate values of the ENUM columns in one list and the ones of
     * the SET columns in another one, and those lists hold one group per column <b>of that
     * kind</b>, not one group per column of the table: the group of a column is the n-th one, n
     * being the number of the columns of that kind before it.
     *
     * @param types the types of every column of the position
     * @param index the index of the column
     * @param kind  the kind of the column (an ENUM or a SET)
     * @return the index of the column in the list of the candidate values
     */
    private static int kindIndex(byte[] types, int index, ColumnType kind) {
        int ordinal = 0;
        for (int i = 0; i < index && i < types.length; i++) {
            if (ColumnType.byCode(types[i] & 0xFF) == kind) {
                ordinal++;
            }
        }
        return ordinal;
    }

    /**
     * The candidate values of an ENUM / SET column.
     *
     * @param all   the candidate values of every column of the position
     * @param index the index of the column
     * @return the candidate values of the column (an empty list when there are none)
     */
    private static List<String> values(List<String[]> all, int index) {
        if (all == null || index < 0 || index >= all.size() || all.get(index) == null) {
            return List.of();
        }
        String[] values = all.get(index);
        return values.length == 0 ? List.of() : List.of(values);
    }

    /**
     * Fills in the size of a column.
     *
     * <p>The metadata of a column of the TABLE_MAP event depends on its type: the maximum byte
     * length of a string, the precision (the low byte) and the scale (the high byte) of a decimal,
     * the fractional seconds of a temporal type, the byte count of a BIT.
     *
     * @param column the definition of the column
     * @param type   the type of the column in the binlog
     * @param meta   the metadata of the column in the TABLE_MAP event
     */
    private static void applySize(ColumnMeta column, ColumnType type, int meta) {
        switch (type) {
            case VARCHAR:
            case VAR_STRING:
            case STRING:
                column.setLength(meta);
                column.setColumnType(declaration(column, "(" + meta + ")"));
                break;
            case DECIMAL:
            case NEWDECIMAL:
                column.setPrecision(meta & 0xFF);
                column.setScale((meta >> 8) & 0xFF);
                column.setColumnType(declaration(column, "(" + column.getPrecision() + "," + column.getScale() + ")"));
                break;
            case DATETIME:
            case DATETIME_V2:
            case TIMESTAMP:
            case TIMESTAMP_V2:
            case TIME:
            case TIME_V2:
                column.setFsp(meta & 0xFF);
                column.setColumnType(declaration(column, column.getFsp() > 0 ? "(" + column.getFsp() + ")" : ""));
                break;
            case BIT:
                // the high byte of the metadata is the byte count of the value minus one, the low
                // byte holds the bits that do not fit in the bytes before
                column.setLength(CellDecoder.bitByteCount(meta));
                column.setColumnType(declaration(column, "(" + column.getLength() + ")"));
                break;
            default:
                column.setColumnType(column.getTypeName().toLowerCase(Locale.ROOT));
                break;
        }
    }

    /**
     * The declaration of a column, of the form {@code varchar(64)}.
     *
     * @param column     the definition of the column
     * @param parameters the parameters of the type
     * @return the declaration
     */
    private static String declaration(ColumnMeta column, String parameters) {
        return column.getTypeName().toLowerCase(Locale.ROOT) + parameters;
    }
}
