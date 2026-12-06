package com.dyrnq.cdc.mysql;

import java.sql.Types;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Normalization of the type of a MySQL column to a <b>type family</b>.
 *
 * <p>The message body only carries the values of a row, so the types are lost on the way to the
 * sink; the schema header carries them next to the values. The <b>source</b> decides the family
 * and the sinks map the family to the type of their own destination - that way a MySQL
 * {@code DATETIME} can land in a PostgreSQL {@code TIMESTAMP} and in an Elasticsearch
 * {@code date}, without the sinks having to know anything about MySQL.
 *
 * <p>The families are the constants of {@link ColumnSchema}.
 */
public final class ColumnTypes {

    /**
     * The type definition with its parameters, for instance {@code varchar(64)},
     * {@code decimal(10,2)}, {@code int(11) unsigned}.
     */
    private static final Pattern PARAMETERIZED = Pattern.compile("^([a-z ]+?)\\s*\\(([^)]*)\\)");

    private ColumnTypes() {}

    /**
     * Determines the type family of a column.
     *
     * <p>The type name reported by JDBC decides it ({@code INT}, {@code BIGINT UNSIGNED},
     * {@code ENUM}); when the name is missing or unknown, the JDBC type code is the fallback.
     *
     * @param column the column metadata
     * @return the type family, {@link ColumnSchema#UNKNOWN} when it cannot be determined
     */
    public static String family(ColumnMeta column) {
        if (column == null) {
            return ColumnSchema.UNKNOWN;
        }
        switch (base(column.getTypeName())) {
            case "tinyint":
                return ColumnSchema.TINYINT;
            case "smallint":
                return ColumnSchema.SMALLINT;
            case "mediumint":
            case "int":
            case "integer":
                return ColumnSchema.INT;
            case "bigint":
                return ColumnSchema.BIGINT;
            case "decimal":
            case "numeric":
            case "dec":
            case "fixed":
                return ColumnSchema.DECIMAL;
            case "float":
                return ColumnSchema.FLOAT;
            case "double":
            case "real":
                return ColumnSchema.DOUBLE;
            case "char":
                return ColumnSchema.CHAR;
            case "varchar":
                return ColumnSchema.VARCHAR;
            case "tinytext":
            case "text":
            case "mediumtext":
            case "longtext":
                return ColumnSchema.TEXT;
            case "binary":
            case "varbinary":
            case "tinyblob":
            case "blob":
            case "mediumblob":
            case "longblob":
                return ColumnSchema.BLOB;
            case "date":
                return ColumnSchema.DATE;
            case "datetime":
            // A TIMESTAMP is rendered in UTC, the same way as a DATETIME
            case "timestamp":
                return ColumnSchema.DATETIME;
            case "time":
                return ColumnSchema.TIME;
            case "year":
                return ColumnSchema.YEAR;
            case "json":
                return ColumnSchema.JSON;
            case "enum":
                return ColumnSchema.ENUM;
            case "set":
                return ColumnSchema.SET;
            case "bit":
                return ColumnSchema.BIT;
            case "vector":
                // The VECTOR type of MySQL 9 holds the bytes of the floats of the vector, and
                // the capture carries them as they are: the binary family is the one that keeps
                // them byte for byte. A vector is not a text, and a landing that reads it as a
                // text would mangle it.
                return ColumnSchema.BLOB;
            case "geometry":
            case "point":
            case "linestring":
            case "polygon":
            case "multipoint":
            case "multilinestring":
            case "multipolygon":
            case "geometrycollection":
                return ColumnSchema.GEOMETRY;
            default:
                return familyByJdbcType(column.getJdbcType());
        }
    }

    /**
     * The fallback of {@link #family(ColumnMeta)}: the family is derived from the JDBC type code.
     *
     * @param jdbcType the JDBC type
     * @return the type family
     */
    private static String familyByJdbcType(int jdbcType) {
        switch (jdbcType) {
            case Types.TINYINT:
                return ColumnSchema.TINYINT;
            case Types.SMALLINT:
                return ColumnSchema.SMALLINT;
            case Types.INTEGER:
                return ColumnSchema.INT;
            case Types.BIGINT:
                return ColumnSchema.BIGINT;
            case Types.DECIMAL:
            case Types.NUMERIC:
                return ColumnSchema.DECIMAL;
            case Types.REAL:
            case Types.FLOAT:
                return ColumnSchema.FLOAT;
            case Types.DOUBLE:
                return ColumnSchema.DOUBLE;
            case Types.CHAR:
                return ColumnSchema.CHAR;
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
                return ColumnSchema.VARCHAR;
            case Types.CLOB:
                return ColumnSchema.TEXT;
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB:
                return ColumnSchema.BLOB;
            case Types.DATE:
                return ColumnSchema.DATE;
            case Types.TIMESTAMP:
                return ColumnSchema.DATETIME;
            case Types.TIME:
                return ColumnSchema.TIME;
            case Types.BIT:
                return ColumnSchema.BIT;
            case Types.OTHER:
                // A MySQL JSON column is reported as LONGVARCHAR by some driver versions,
                // a geometry column as BINARY - both are recognized by the type name
                return ColumnSchema.UNKNOWN;
            default:
                return ColumnSchema.UNKNOWN;
        }
    }

    /**
     * Parses the declared length out of a type definition ({@code varchar(64)}).
     *
     * @param columnType the type definition
     * @return the length, 0 when there is none
     */
    public static int parseLength(String columnType) {
        String[] parts = parameters(columnType);
        return parts.length == 0 ? 0 : parseInt(parts[0]);
    }

    /**
     * Parses the declared precision out of a type definition ({@code decimal(10,2)}).
     *
     * @param columnType the type definition
     * @return the precision, 0 when there is none
     */
    public static int parsePrecision(String columnType) {
        String[] parts = parameters(columnType);
        return parts.length == 0 ? 0 : parseInt(parts[0]);
    }

    /**
     * Parses the declared scale out of a type definition ({@code decimal(10,2)}).
     *
     * @param columnType the type definition
     * @return the scale, 0 when there is none
     */
    public static int parseScale(String columnType) {
        String[] parts = parameters(columnType);
        return parts.length < 2 ? 0 : parseInt(parts[1]);
    }

    /**
     * Parses the fractional seconds out of a type definition ({@code datetime(6)}).
     *
     * @param columnType the type definition
     * @return the fractional seconds, 0 when there are none
     */
    public static int parseFsp(String columnType) {
        String[] parts = parameters(columnType);
        return parts.length == 0 ? 0 : parseInt(parts[0]);
    }

    /**
     * Splits the parameters of a type definition.
     *
     * @param columnType the type definition
     * @return the parameters, an empty array when there are none
     */
    private static String[] parameters(String columnType) {
        if (columnType == null) {
            return new String[0];
        }
        Matcher matcher = PARAMETERIZED.matcher(normalize(columnType));
        if (!matcher.matches()) {
            return new String[0];
        }
        return matcher.group(2).split(",");
    }

    /**
     * @param value the value to parse
     * @return the parsed number, 0 when it is not a number
     */
    private static int parseInt(String value) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /**
     * The name of a type without its parameters: {@code vector(3)} is a {@code vector}.
     *
     * <p>The JDBC reports the name of a type without its parameters, but the declaration of a
     * column ({@code information_schema.columns.COLUMN_TYPE}) holds them, and a type that the
     * JDBC does not know (the {@code VECTOR} type of MySQL 9) is reported by some drivers with
     * the parameters of its declaration.
     *
     * @param typeName the type name
     * @return the name of the type, without its parameters
     */
    private static String base(String typeName) {
        String normalized = normalize(typeName);
        int index = normalized.indexOf('(');
        return index > 0 ? normalized.substring(0, index).trim() : normalized;
    }

    /**
     * Normalizes a type name: lower case, without the {@code unsigned} suffix.
     *
     * @param typeName the type name
     * @return the normalized type name
     */
    private static String normalize(String typeName) {
        if (typeName == null) {
            return "";
        }
        String lower = typeName.toLowerCase(Locale.ROOT).trim();
        int index = lower.indexOf(" unsigned");
        if (index > 0) {
            lower = lower.substring(0, index);
        }
        return lower;
    }
}
