package com.dyrnq.cdc.sink.jdbc;

import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The type mapping of PostgreSQL.
 *
 * <p>Two things differ from the mapping of MySQL:
 * <ul>
 *     <li>the binary types are {@code BYTEA} and not {@code BLOB};</li>
 *     <li>a JSON document is a {@code JSONB} and not a {@code JSON}.</li>
 * </ul>
 *
 * <p>The date and the time keep their wall clock: a {@code DATETIME} of the source is rendered in
 * UTC by the capture, so it lands in a {@code TIMESTAMP} (without the time zone) - the value that
 * comes out of the destination is the value that went in.
 */
public class PostgresTypeMapper implements TypeMapper {

    @Override
    public String typeOf(ColumnSchema column) {
        switch (column.type()) {
            case ColumnSchema.TINYINT:
            case ColumnSchema.YEAR:
                // an unsigned TINYINT holds 255: a SMALLINT is enough
                return "SMALLINT";
            case ColumnSchema.SMALLINT:
                // an unsigned SMALLINT holds 65535, a signed one only 32767
                return column.unsigned() ? "NUMERIC(5,0)" : "SMALLINT";
            case ColumnSchema.INT:
                // an unsigned INT holds 4294967295, a signed one only 2147483647
                return column.unsigned() ? "NUMERIC(10,0)" : "INTEGER";
            case ColumnSchema.BIGINT:
                // an unsigned BIGINT does not fit into a signed one
                return column.unsigned() ? "NUMERIC(20,0)" : "BIGINT";
            case ColumnSchema.DECIMAL:
                return TypeMapper.precise("NUMERIC", column.precision(), column.scale(), 10, 0);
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
                return "BYTEA";
            case ColumnSchema.JSON:
                return "JSONB";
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
