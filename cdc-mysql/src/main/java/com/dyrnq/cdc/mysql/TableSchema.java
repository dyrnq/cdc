package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.TableSchemaInfo;

/**
 * Table schema snapshot.
 */
public class TableSchema {

    /**
     * Database name.
     */
    private final String db;

    /**
     * Table name.
     */
    private final String table;

    /**
     * Column definitions, in table column order.
     */
    private final List<ColumnMeta> columns;

    /**
     * Primary key column names, ordered by KEY_SEQ.
     */
    private final List<String> primaryKeys;

    /**
     * The cached form of this schema (the {@link #toSchemaInfo()} of it).
     *
     * <p>Every record of a table carries the same schema, so it is only built once.
     */
    private volatile TableSchemaInfo schemaInfo;

    public TableSchema(String db, String table, List<ColumnMeta> columns, List<String> primaryKeys) {
        this.db = db;
        this.table = table;
        this.columns = Collections.unmodifiableList(columns);
        this.primaryKeys = Collections.unmodifiableList(primaryKeys);
    }

    /**
     * @return database name
     */
    public String getDb() {
        return db;
    }

    /**
     * @return table name
     */
    public String getTable() {
        return table;
    }

    /**
     * @return column definitions, in table column order
     */
    public List<ColumnMeta> getColumns() {
        return columns;
    }

    /**
     * @return primary key column names, ordered by KEY_SEQ
     */
    public List<String> getPrimaryKeys() {
        return primaryKeys;
    }

    /**
     * @return number of columns
     */
    public int size() {
        return columns.size();
    }

    /**
     * Gets the column definition by column index (0 based).
     *
     * @param index column index
     * @return the column definition, {@code null} when out of range
     */
    public ColumnMeta column(int index) {
        if (index < 0 || index >= columns.size()) {
            return null;
        }
        return columns.get(index);
    }

    /**
     * Gets the column definition by column name.
     *
     * <p>The name of a column of MySQL does not have a case (the names of the binlog and the ones
     * of the JDBC are the same name), so the lookup does not have one either.
     *
     * @param name the column name
     * @return the column definition, {@code null} when the table has no such column
     */
    public ColumnMeta column(String name) {
        if (name == null) {
            return null;
        }
        for (ColumnMeta column : columns) {
            if (name.equalsIgnoreCase(column.getName())) {
                return column;
            }
        }
        return null;
    }

    /**
     * @return the qualified table name, of the form {@code db.table}
     */
    public String qualifiedName() {
        return db + "." + table;
    }

    /**
     * Converts the schema into the form the {@code cdc.schema} header carries.
     *
     * <p>This is the piece of metadata the message body cannot carry: the names of the columns,
     * their types and the primary key. A sink that has it can create the table of the destination
     * with the right types and can address a row by the names of its primary key columns.
     *
     * @return the schema of the table
     */
    public TableSchemaInfo toSchemaInfo() {
        TableSchemaInfo cached = schemaInfo;
        if (cached == null) {
            cached = buildSchemaInfo();
            schemaInfo = cached;
        }
        return cached;
    }

    /**
     * Builds the schema of the table out of its column definitions.
     *
     * @return the schema of the table
     */
    private TableSchemaInfo buildSchemaInfo() {
        List<ColumnSchema> infos = new ArrayList<>(columns.size());
        for (ColumnMeta column : columns) {
            infos.add(new ColumnSchema(
                    column.getName(),
                    ColumnTypes.family(column),
                    column.getLength(),
                    column.getPrecision(),
                    column.getScale(),
                    column.getFsp(),
                    column.isNullable(),
                    column.isPrimaryKey(),
                    column.isUnsigned()));
        }
        return new TableSchemaInfo(infos, primaryKeys);
    }
}
