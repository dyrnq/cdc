package com.dyrnq.cdc.sink.postgresql;

import java.util.Locale;

/**
 * The mapping of the types of MySQL to the types of PostgreSQL.
 *
 * <p>It is used by the translation of the DDL: the DDL of the source names the types of MySQL,
 * the destination speaks PostgreSQL.
 *
 * <p>The mapping keeps the value intact: an unsigned integer does not fit into the signed integer
 * of PostgreSQL, it becomes a {@code NUMERIC} of the size of its range, a binary value becomes a
 * {@code BYTEA}, a JSON document becomes a {@code JSONB}.
 */
public final class PostgresTypes {

    private PostgresTypes() {}

    /**
     * The type of PostgreSQL that holds the values of a column of MySQL.
     *
     * @param mysqlType the type of MySQL, as it is written in the DDL (e.g. {@code int(11)
     *                  unsigned})
     * @return the type of PostgreSQL
     */
    public static String of(String mysqlType) {
        if (mysqlType == null || mysqlType.isBlank()) {
            return "TEXT";
        }
        String text = mysqlType.trim().toLowerCase(Locale.ROOT);
        boolean unsigned = text.contains("unsigned");
        String name = name(text);
        String args = args(text);
        switch (name) {
            case "tinyint":
                // a TINYINT(1) is a boolean in MySQL
                if ("1".equals(args)) {
                    return "BOOLEAN";
                }
                // an unsigned TINYINT holds 255, a SMALLINT holds 32767: it fits
                return "SMALLINT";
            case "smallint":
                // an unsigned SMALLINT holds 65535, a signed one only 32767
                return unsigned ? "NUMERIC(5,0)" : "SMALLINT";
            case "mediumint":
                // an unsigned MEDIUMINT holds 16777215
                return unsigned ? "NUMERIC(8,0)" : "INTEGER";
            case "int":
            case "integer":
                // an unsigned INT holds 4294967295, a signed one only 2147483647
                return unsigned ? "NUMERIC(10,0)" : "INTEGER";
            case "bigint":
                // an unsigned BIGINT does not fit into a signed one
                return unsigned ? "NUMERIC(20,0)" : "BIGINT";
            case "decimal":
            case "numeric":
                return precise(args);
            case "float":
                return "REAL";
            case "double":
            case "real":
            case "double precision":
                return "DOUBLE PRECISION";
            case "bit":
                return "1".equals(args) ? "BOOLEAN" : "BYTEA";
            case "char":
                return "CHAR(" + length(args, 1) + ")";
            case "varchar":
                return "VARCHAR(" + length(args, 255) + ")";
            case "tinytext":
            case "text":
            case "mediumtext":
            case "longtext":
                return "TEXT";
            case "binary":
            case "varbinary":
            case "tinyblob":
            case "blob":
            case "mediumblob":
            case "longblob":
                return "BYTEA";
            case "json":
                return "JSONB";
            case "enum":
            case "set":
                // the values are already the labels of MySQL
                return "TEXT";
            case "date":
                return "DATE";
            case "datetime":
            case "timestamp":
                return temporal("TIMESTAMP", args);
            case "time":
                return temporal("TIME", args);
            case "year":
                return "SMALLINT";
            default:
                return "TEXT";
        }
    }

    /**
     * The name of the type, without its arguments.
     *
     * @param text the type of MySQL, in lower case
     * @return the name of the type
     */
    private static String name(String text) {
        int cut = text.indexOf('(');
        String head = cut < 0 ? text : text.substring(0, cut);
        head = head.trim();
        int space = head.indexOf(' ');
        if (space > 0) {
            head = head.substring(0, space);
        }
        return head;
    }

    /**
     * The arguments of the type, without the parentheses.
     *
     * @param text the type of MySQL, in lower case
     * @return the arguments, empty when the type has none
     */
    private static String args(String text) {
        int open = text.indexOf('(');
        if (open < 0) {
            return "";
        }
        int close = text.indexOf(')', open);
        if (close < 0) {
            return "";
        }
        return text.substring(open + 1, close).trim();
    }

    /**
     * The length of a type.
     *
     * @param args     the arguments of the type
     * @param fallback the length to use when the type does not declare one
     * @return the length
     */
    private static int length(String args, int fallback) {
        if (args.isEmpty()) {
            return fallback;
        }
        try {
            return Math.max(1, Integer.parseInt(args.split(",")[0].trim()));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /**
     * A decimal with a precision and a scale.
     *
     * @param args the arguments of the type ({@code 10,2})
     * @return the type
     */
    private static String precise(String args) {
        int precision = 10;
        int scale = 0;
        if (!args.isEmpty()) {
            String[] parts = args.split(",");
            try {
                precision = Math.max(1, Integer.parseInt(parts[0].trim()));
                if (parts.length > 1) {
                    scale = Math.max(0, Integer.parseInt(parts[1].trim()));
                }
            } catch (NumberFormatException e) {
                precision = 10;
                scale = 0;
            }
        }
        if (scale > precision) {
            scale = precision;
        }
        return "NUMERIC(" + precision + "," + scale + ")";
    }

    /**
     * A type with the fractional seconds.
     *
     * @param base the name of the type
     * @param args the arguments of the type ({@code 3})
     * @return the type
     */
    private static String temporal(String base, String args) {
        int fsp = 0;
        if (!args.isEmpty()) {
            try {
                fsp = Math.max(0, Math.min(6, Integer.parseInt(args.trim())));
            } catch (NumberFormatException e) {
                fsp = 0;
            }
        }
        return fsp > 0 ? base + "(" + fsp + ")" : base;
    }
}
