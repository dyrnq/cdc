package com.dyrnq.cdc.sink.jdbc;

import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The type mapping of the standard SQL: it is the fallback for the databases that have no
 * dialect of their own.
 *
 * <p>Only the types that every SQL database understands are used, so the landing works even
 * when the destination is an unknown one.
 */
public class StandardTypeMapper implements TypeMapper {

    @Override
    public String typeOf(ColumnSchema column) {
        switch (column.type()) {
            case ColumnSchema.TINYINT:
            case ColumnSchema.YEAR:
                // an unsigned TINYINT holds 255: a SMALLINT is enough
                return "SMALLINT";
            case ColumnSchema.SMALLINT:
                // an unsigned SMALLINT holds 65535, a signed one only 32767
                return column.unsigned() ? "DECIMAL(5,0)" : "SMALLINT";
            case ColumnSchema.INT:
                // an unsigned INT holds 4294967295, a signed one only 2147483647
                return column.unsigned() ? "DECIMAL(10,0)" : "INTEGER";
            case ColumnSchema.BIGINT:
                // an unsigned BIGINT does not fit into a signed one
                return column.unsigned() ? "DECIMAL(20,0)" : "BIGINT";
            case ColumnSchema.DECIMAL:
                return TypeMapper.precise("DECIMAL", column.precision(), column.scale(), 10, 0);
            case ColumnSchema.FLOAT:
                return "REAL";
            case ColumnSchema.DOUBLE:
                return "DOUBLE PRECISION";
            case ColumnSchema.CHAR:
                return TypeMapper.sized("CHAR", column.length(), 1);
            case ColumnSchema.VARCHAR:
                return TypeMapper.sized("VARCHAR", column.length(), 255);
            case ColumnSchema.TEXT:
            case ColumnSchema.ENUM:
            case ColumnSchema.SET:
                return "TEXT";
            case ColumnSchema.BLOB:
            case ColumnSchema.BIT:
            case ColumnSchema.GEOMETRY:
                return "BLOB";
            case ColumnSchema.JSON:
                return "TEXT";
            case ColumnSchema.DATE:
                return "DATE";
            case ColumnSchema.DATETIME:
                return TypeMapper.temporal("TIMESTAMP", column.fsp());
            case ColumnSchema.TIME:
                return TypeMapper.temporal("TIME", column.fsp());
            default:
                return "VARCHAR(255)";
        }
    }
}
