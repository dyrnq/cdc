package com.dyrnq.cdc.sink.jdbc;

import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The type mapping of MySQL (and of MariaDB, which understands the same types).
 *
 * <p>The types of the source are the types of the destination, so the mapping keeps the size of
 * the column: a {@code VARCHAR(64)} stays a {@code VARCHAR(64)}.
 */
public class MysqlTypeMapper implements TypeMapper {

    @Override
    public String typeOf(ColumnSchema column) {
        switch (column.type()) {
            case ColumnSchema.TINYINT:
                return column.unsigned() ? "TINYINT UNSIGNED" : "TINYINT";
            case ColumnSchema.SMALLINT:
                return column.unsigned() ? "SMALLINT UNSIGNED" : "SMALLINT";
            case ColumnSchema.INT:
                return column.unsigned() ? "INT UNSIGNED" : "INT";
            case ColumnSchema.BIGINT:
                return column.unsigned() ? "BIGINT UNSIGNED" : "BIGINT";
            case ColumnSchema.DECIMAL:
                return TypeMapper.precise("DECIMAL", column.precision(), column.scale(), 10, 0);
            case ColumnSchema.FLOAT:
                return "FLOAT";
            case ColumnSchema.DOUBLE:
                return "DOUBLE";
            case ColumnSchema.CHAR:
                return TypeMapper.sized("CHAR", column.length(), 1);
            case ColumnSchema.VARCHAR:
                return TypeMapper.sized("VARCHAR", column.length(), 255);
            case ColumnSchema.TEXT:
                return text(column.length());
            case ColumnSchema.ENUM:
            case ColumnSchema.SET:
                // the value is the label, not the index of the binlog
                return "TEXT";
            case ColumnSchema.BLOB:
            case ColumnSchema.BIT:
            case ColumnSchema.GEOMETRY:
                return blob(column.length());
            case ColumnSchema.JSON:
                return "JSON";
            case ColumnSchema.DATE:
                return "DATE";
            case ColumnSchema.DATETIME:
                return TypeMapper.temporal("DATETIME", column.fsp());
            case ColumnSchema.TIME:
                return TypeMapper.temporal("TIME", column.fsp());
            case ColumnSchema.YEAR:
                return "YEAR";
            default:
                return "VARCHAR(255)";
        }
    }

    /**
     * The text type of the size of the column: MySQL has four of them.
     *
     * @param length the length of the column
     * @return the type
     */
    private static String text(int length) {
        if (length <= 0) {
            return "TEXT";
        }
        if (length <= 255) {
            return "TINYTEXT";
        }
        if (length <= 65535) {
            return "TEXT";
        }
        if (length <= 16_777_215) {
            return "MEDIUMTEXT";
        }
        return "LONGTEXT";
    }

    /**
     * The binary type of the size of the column: MySQL has four of them.
     *
     * @param length the length of the column
     * @return the type
     */
    private static String blob(int length) {
        if (length <= 0) {
            return "BLOB";
        }
        if (length <= 255) {
            return "TINYBLOB";
        }
        if (length <= 65535) {
            return "BLOB";
        }
        if (length <= 16_777_215) {
            return "MEDIUMBLOB";
        }
        return "LONGBLOB";
    }
}
