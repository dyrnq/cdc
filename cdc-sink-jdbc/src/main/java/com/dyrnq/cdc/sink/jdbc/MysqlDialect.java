package com.dyrnq.cdc.sink.jdbc;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The dialect of MySQL (and of MariaDB, which understands the same statements).
 *
 * <p>The upsert is {@code INSERT ... ON DUPLICATE KEY UPDATE}: MySQL does not need a conflict
 * target, it looks at every unique key of the table - so the row is overwritten when the primary
 * key matches, and the technical key column is honoured as well.
 *
 * <p>That is also why the upsert cannot be used on a table that has a unique key the conflict
 * target does not cover: MySQL would overwrite the row it conflicts with (see
 * {@link #addressesConflictTarget()}).
 */
public class MysqlDialect extends AbstractJdbcDialect {

    private final TypeMapper typeMapper = new MysqlTypeMapper();

    @Override
    public String name() {
        return "mysql";
    }

    @Override
    protected char quoteChar() {
        return '`';
    }

    @Override
    protected String tableSuffix() {
        return " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
    }

    @Override
    public String catalog(String schema) {
        return schema == null || schema.isBlank() ? null : schema;
    }

    @Override
    public String schemaPattern(String schema) {
        return null;
    }

    @Override
    public String createSchemaSql(String schema) {
        return "CREATE DATABASE IF NOT EXISTS " + quote(schema);
    }

    @Override
    public TypeMapper typeMapper() {
        return typeMapper;
    }

    @Override
    public String alterColumnTypeSql(String qualifiedTable, ColumnSchema column) {
        // MODIFY COLUMN replaces the whole definition of the column, so the nullability has to be
        // named again - otherwise a NOT NULL column would silently become nullable
        return "ALTER TABLE " + qualifiedTable + " MODIFY COLUMN " + columnDefinition(column);
    }

    @Override
    public String dropPrimaryKeySql(String qualifiedTable) {
        return "ALTER TABLE " + qualifiedTable + " DROP PRIMARY KEY";
    }

    @Override
    public String upsertSql(String qualifiedTable, List<String> columns, List<String> keyColumns) {
        StringBuilder sb = new StringBuilder();
        sb.append("INSERT INTO ")
                .append(qualifiedTable)
                .append(" (")
                .append(quoteAll(columns))
                .append(") VALUES (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append("?");
        }
        sb.append(") ON DUPLICATE KEY UPDATE ");
        boolean first = true;
        for (String column : columns) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(quote(column)).append(" = VALUES(").append(quote(column)).append(")");
        }
        return sb.toString();
    }

    @Override
    public boolean addressesConflictTarget() {
        // MySQL has no conflict target in its upsert: it looks at every unique key of the
        // table, and it overwrites the row it conflicts with.
        return false;
    }

    @Override
    public void bindJson(PreparedStatement statement, int index, String json) throws SQLException {
        statement.setString(index, json);
    }

    @Override
    public void bindTime(PreparedStatement statement, int index, String text) throws SQLException {
        // MySQL understands a time that is negative and longer than a day
        statement.setString(index, text);
    }
}
