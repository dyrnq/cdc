package com.dyrnq.cdc.sink.jdbc;

import java.sql.Types;
import java.util.Locale;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The normalization of the type of a column of the <b>destination</b> to a type family.
 *
 * <p>It is the counterpart of the normalization the capture does ({@code cdc-mysql/.../ColumnTypes.java}):
 * both sides end up with the same family, so the sink can tell whether the column of the
 * destination is wide enough for the column of the source.
 */
public final class TargetTypes {

    private TargetTypes() {}

    /**
     * The family of the type of a column of the destination.
     *
     * @param typeName the name of the type, as the database reports it
     * @param jdbcType the JDBC type of the column
     * @return the family, {@link ColumnSchema#UNKNOWN} when it cannot be determined
     */
    public static String family(String typeName, int jdbcType) {
        String name = base(typeName);
        switch (name) {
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
                return ColumnSchema.DECIMAL;
            case "float":
            case "real":
                return ColumnSchema.FLOAT;
            case "double":
            case "double precision":
                return ColumnSchema.DOUBLE;
            case "char":
            case "nchar":
                return ColumnSchema.CHAR;
            case "varchar":
            case "nvarchar":
                return ColumnSchema.VARCHAR;
            case "text":
            case "tinytext":
            case "mediumtext":
            case "longtext":
            case "clob":
            case "longvarchar":
                return ColumnSchema.TEXT;
            case "enum":
            case "set":
                return ColumnSchema.VARCHAR;
            case "binary":
            case "varbinary":
            case "tinyblob":
            case "blob":
            case "mediumblob":
            case "longblob":
            case "bytea":
                return ColumnSchema.BLOB;
            case "vector":
                // The VECTOR type of MySQL 9 holds the bytes of the floats of the vector: it is
                // a binary column, and the bytes are what the sink carries into it.
                return ColumnSchema.BLOB;
            case "date":
                return ColumnSchema.DATE;
            case "datetime":
            case "timestamp":
                return ColumnSchema.DATETIME;
            case "time":
                return ColumnSchema.TIME;
            case "year":
                return ColumnSchema.YEAR;
            case "json":
            case "jsonb":
                return ColumnSchema.JSON;
            case "boolean":
            case "bool":
                // a boolean is its own family: the value of the column is a boolean and not a
                // number, and the sink has to bind it as such
                return ColumnSchema.BOOLEAN;
            default:
                return familyByJdbcType(jdbcType);
        }
    }

    /**
     * The name of a type without its parameters: {@code vector(3)} is a {@code vector}.
     *
     * <p>A driver that does not know a type (the {@code VECTOR} type of MySQL 9) may report it
     * with the parameters of its declaration, and the family is the one of the type, not of its
     * declaration.
     *
     * @param typeName the name of the type, as the database reports it
     * @return the name of the type, without its parameters
     */
    private static String base(String typeName) {
        String normalized = normalize(typeName);
        int index = normalized.indexOf('(');
        return index > 0 ? normalized.substring(0, index).trim() : normalized;
    }

    /**
     * Normalizes the name of a type: lower case, without the {@code unsigned} suffix.
     *
     * <p>An unsigned column has the family of its signed counterpart (the capture does the same,
     * see {@code cdc-mysql/.../ColumnTypes.java}): the family says how wide the column is, not
     * whether it is signed. The sign is carried by the {@code unsigned} flag of the column, and
     * the value of an unsigned column can be bigger than the biggest signed one.
     *
     * @param typeName the name of the type, as the database reports it
     * @return the normalized name
     */
    private static String normalize(String typeName) {
        if (typeName == null) {
            return "";
        }
        String lower = typeName.trim().toLowerCase(Locale.ROOT);
        int index = lower.indexOf(" unsigned");
        if (index > 0) {
            lower = lower.substring(0, index);
        }
        return lower.trim();
    }

    /**
     * The fallback of {@link #family(String, int)}: the family is derived from the JDBC type code.
     *
     * @param jdbcType the JDBC type
     * @return the family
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
                return ColumnSchema.TINYINT;
            case Types.BOOLEAN:
                return ColumnSchema.BOOLEAN;
            default:
                return ColumnSchema.UNKNOWN;
        }
    }
}
