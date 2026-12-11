package com.dyrnq.cdc.sink.jdbc;

import java.util.ArrayList;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The part of the dialect that is the same in every database: the quoting of the identifiers, the
 * definition of the columns and the statements that touch the constraints.
 *
 * <p>What is left to the implementations is the upsert, the widening of a column, the drop of the
 * primary key and the binding of a JSON document.
 */
public abstract class AbstractJdbcDialect implements JdbcDialect {

    /**
     * The character that quotes an identifier.
     *
     * @return the quote character
     */
    protected abstract char quoteChar();

    /**
     * The suffix of the statement that creates a table (the engine of MySQL, nothing elsewhere).
     *
     * @return the suffix
     */
    protected String tableSuffix() {
        return "";
    }

    /**
     * The definition of one column, as it is written in the DDL.
     *
     * @param column the schema of the column
     * @return the definition
     */
    protected String columnDefinition(ColumnSchema column) {
        StringBuilder sb = new StringBuilder();
        sb.append(quote(column.name())).append(" ").append(columnType(column));
        if (!column.nullable()) {
            sb.append(" NOT NULL");
        }
        return sb.toString();
    }

    /**
     * Quotes a list of identifiers.
     *
     * @param identifiers the identifiers
     * @return the quoted identifiers, comma separated
     */
    protected String quoteAll(List<String> identifiers) {
        List<String> quoted = new ArrayList<>(identifiers.size());
        for (String identifier : identifiers) {
            quoted.add(quote(identifier));
        }
        return String.join(", ", quoted);
    }

    /**
     * Appends a list of columns of a table to a statement.
     *
     * <p>The columns are named with the table they belong to: a statement that reads the columns
     * of a table and writes them into another one has to tell them apart.
     *
     * @param sb            the statement
     * @param qualifiedTable the name of the table the columns belong to
     * @param columns       the columns
     */
    protected void appendColumns(StringBuilder sb, String qualifiedTable, List<String> columns) {
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(qualifiedTable).append(".").append(quote(columns.get(i)));
        }
    }

    @Override
    public String quote(String identifier) {
        if (identifier == null) {
            return "";
        }
        char q = quoteChar();
        // the quote character inside an identifier is doubled
        return q + identifier.replace(String.valueOf(q), String.valueOf(q) + q) + q;
    }

    @Override
    public String qualifiedName(String schema, String table) {
        if (schema == null || schema.isBlank()) {
            return quote(table);
        }
        return quote(schema) + "." + quote(table);
    }

    @Override
    public String createTableSql(String qualifiedTable, List<ColumnSchema> columns, List<String> primaryKeys) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE IF NOT EXISTS ").append(qualifiedTable).append(" (");
        boolean first = true;
        for (ColumnSchema column : columns) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(columnDefinition(column));
        }
        if (primaryKeys != null && !primaryKeys.isEmpty()) {
            sb.append(", PRIMARY KEY (").append(quoteAll(primaryKeys)).append(")");
        }
        sb.append(")");
        sb.append(tableSuffix());
        return sb.toString();
    }

    @Override
    public String addColumnSql(String qualifiedTable, ColumnSchema column) {
        return "ALTER TABLE " + qualifiedTable + " ADD COLUMN " + columnDefinition(column);
    }

    @Override
    public String addPrimaryKeySql(String qualifiedTable, List<String> primaryKeys) {
        return "ALTER TABLE " + qualifiedTable + " ADD PRIMARY KEY (" + quoteAll(primaryKeys) + ")";
    }

    @Override
    public String addUniqueSql(String qualifiedTable, String constraint, List<String> columns) {
        return "ALTER TABLE " + qualifiedTable + " ADD CONSTRAINT " + quote(constraint) + " UNIQUE ("
                + quoteAll(columns) + ")";
    }

    @Override
    public String deleteSql(String qualifiedTable, List<String> keyColumns) {
        StringBuilder sb = new StringBuilder();
        sb.append("DELETE FROM ").append(qualifiedTable).append(" WHERE ");
        boolean first = true;
        for (String key : keyColumns) {
            if (!first) {
                sb.append(" AND ");
            }
            first = false;
            sb.append(quote(key)).append(" = ?");
        }
        return sb.toString();
    }

    @Override
    public String updateSql(String qualifiedTable, List<String> columns, List<String> keyColumns) {
        StringBuilder sb = new StringBuilder();
        sb.append("UPDATE ").append(qualifiedTable).append(" SET ");
        boolean first = true;
        for (String column : columns) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(quote(column)).append(" = ?");
        }
        sb.append(" WHERE ");
        first = true;
        for (String key : keyColumns) {
            if (!first) {
                sb.append(" AND ");
            }
            first = false;
            sb.append(quote(key)).append(" = ?");
        }
        return sb.toString();
    }

    @Override
    public String insertSql(String qualifiedTable, List<String> columns) {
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
        sb.append(")");
        return sb.toString();
    }

    @Override
    public String existsSql(String qualifiedTable, List<String> keyColumns) {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT COUNT(*) FROM ").append(qualifiedTable).append(" WHERE ");
        boolean first = true;
        for (String key : keyColumns) {
            if (!first) {
                sb.append(" AND ");
            }
            first = false;
            sb.append(quote(key)).append(" = ?");
        }
        return sb.toString();
    }
}
