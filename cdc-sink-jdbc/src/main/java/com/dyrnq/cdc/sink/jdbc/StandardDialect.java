package com.dyrnq.cdc.sink.jdbc;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The dialect of the standard SQL: the fallback for the databases that have no dialect of their
 * own.
 *
 * <p>The upsert is a {@code MERGE} (SQL:2003): the row is written from a derived table of values,
 * and the conflict target is the join condition of the {@code MERGE}.
 */
public class StandardDialect extends AbstractJdbcDialect {

    private final TypeMapper typeMapper = new StandardTypeMapper();

    @Override
    public String name() {
        return "standard";
    }

    @Override
    protected char quoteChar() {
        return '"';
    }

    @Override
    public String catalog(String schema) {
        return null;
    }

    @Override
    public String schemaPattern(String schema) {
        return schema == null || schema.isBlank() ? null : schema;
    }

    @Override
    public String createSchemaSql(String schema) {
        return "CREATE SCHEMA IF NOT EXISTS " + quote(schema);
    }

    @Override
    public TypeMapper typeMapper() {
        return typeMapper;
    }

    @Override
    public String alterColumnTypeSql(String qualifiedTable, ColumnSchema column) {
        return "ALTER TABLE " + qualifiedTable + " ALTER COLUMN " + quote(column.name()) + " TYPE "
                + columnType(column);
    }

    @Override
    public String dropPrimaryKeySql(String qualifiedTable) {
        return "ALTER TABLE " + qualifiedTable + " DROP PRIMARY KEY";
    }

    @Override
    public String upsertSql(String qualifiedTable, List<String> columns, List<String> keyColumns) {
        StringBuilder sb = new StringBuilder();
        sb.append("MERGE INTO ").append(qualifiedTable).append(" AS t USING (VALUES (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append("?");
        }
        sb.append(")) AS s (").append(quoteAll(columns)).append(") ON ");
        boolean first = true;
        for (String key : keyColumns) {
            if (!first) {
                sb.append(" AND ");
            }
            first = false;
            sb.append("t.").append(quote(key)).append(" = s.").append(quote(key));
        }
        sb.append(" WHEN MATCHED THEN UPDATE SET ");
        first = true;
        for (String column : columns) {
            if (keyColumns.contains(column)) {
                continue;
            }
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append("t.").append(quote(column)).append(" = s.").append(quote(column));
        }
        if (first) {
            sb.append("t.").append(quote(keyColumns.get(0))).append(" = s.").append(quote(keyColumns.get(0)));
        }
        sb.append(" WHEN NOT MATCHED THEN INSERT (").append(quoteAll(columns)).append(") VALUES (");
        first = true;
        for (String column : columns) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append("s.").append(quote(column));
        }
        sb.append(")");
        return sb.toString();
    }

    @Override
    public void bindJson(PreparedStatement statement, int index, String json) throws SQLException {
        statement.setString(index, json);
    }

    @Override
    public void bindTime(PreparedStatement statement, int index, String text) throws SQLException {
        statement.setString(index, text);
    }
}
