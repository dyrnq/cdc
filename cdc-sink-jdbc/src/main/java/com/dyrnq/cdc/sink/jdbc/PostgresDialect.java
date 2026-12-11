package com.dyrnq.cdc.sink.jdbc;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The dialect of PostgreSQL.
 *
 * <p>The upsert is {@code INSERT ... ON CONFLICT (...) DO UPDATE}: PostgreSQL needs the conflict
 * target, so it is the primary key of the table - the one the sink created out of the primary key
 * of the source (or the technical key column, when the source table has no primary key).
 */
public class PostgresDialect extends AbstractJdbcDialect {

    private final TypeMapper typeMapper = new PostgresTypeMapper();

    @Override
    public String name() {
        return "postgres";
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
        // ALTER COLUMN ... TYPE leaves the nullability of the column alone
        return "ALTER TABLE " + qualifiedTable + " ALTER COLUMN " + quote(column.name()) + " TYPE "
                + columnType(column);
    }

    @Override
    public String dropPrimaryKeySql(String qualifiedTable) {
        // the constraint of the primary key is named after the table by PostgreSQL itself
        String table =
                qualifiedTable.substring(qualifiedTable.lastIndexOf('.') + 1).replace("\"", "");
        return "ALTER TABLE " + qualifiedTable + " DROP CONSTRAINT IF EXISTS " + quote(table + "_pkey");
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
        sb.append(") ON CONFLICT (").append(quoteAll(keyColumns)).append(") DO UPDATE SET ");
        boolean first = true;
        for (String column : columns) {
            if (keyColumns.contains(column)) {
                // the conflict target cannot be updated
                continue;
            }
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(quote(column)).append(" = EXCLUDED.").append(quote(column));
        }
        if (first) {
            // every column is part of the conflict target: there is nothing to update
            sb.append(quote(keyColumns.get(0))).append(" = EXCLUDED.").append(quote(keyColumns.get(0)));
        }
        return sb.toString();
    }

    @Override
    public void bindJson(PreparedStatement statement, int index, String json) throws SQLException {
        // the driver sends the text as it is, PostgreSQL casts it into the JSONB of the column
        statement.setObject(index, json, Types.OTHER);
    }

    @Override
    public List<String> renameTableSql(String schema, List<RenamePair> renames) {
        List<String> statements = new ArrayList<>();
        if (renames == null) {
            return statements;
        }
        for (RenamePair pair : renames) {
            // The new name of a table of PostgreSQL cannot be qualified: the table stays in the
            // schema it is in.
            statements.add(
                    "ALTER TABLE " + qualifiedName(schema, pair.oldTable()) + " RENAME TO " + quote(pair.newTable()));
        }
        return statements;
    }

    @Override
    public String mergeRowsSql(
            String schema, String target, String source, List<String> columns, List<String> keyColumns) {
        String targetName = qualifiedName(schema, target);
        String sourceName = qualifiedName(schema, source);
        StringBuilder sb = new StringBuilder();
        sb.append("INSERT INTO ")
                .append(targetName)
                .append(" (")
                .append(quoteAll(columns))
                .append(") SELECT ");
        appendColumns(sb, sourceName, columns);
        // The row of the target is the newer one (the rows of the new name were written after the
        // rename), so the conflict leaves it alone.
        sb.append(" FROM ").append(sourceName).append(" ON CONFLICT DO NOTHING");
        return sb.toString();
    }

    @Override
    public void bindTime(PreparedStatement statement, int index, String text) throws SQLException {
        // the time of PostgreSQL is a time of the day: a value that does not fit is refused
        try {
            statement.setObject(index, LocalTime.parse(text, DateTimeFormatter.ISO_LOCAL_TIME));
        } catch (DateTimeParseException e) {
            // MySQL allows a negative time and a time that is longer than a day: the value does
            // not fit into a time of the day, and it will never land. The failure is the one of
            // a value that does not fit the column of the destination, so that the landing does
            // not retry it for ever.
            throw new IllegalArgumentException("illegal time: '" + text + "'", e);
        }
    }
}
