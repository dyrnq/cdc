package com.dyrnq.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The dialect of a JDBC database: everything the landing needs that is <b>not</b> standard SQL.
 *
 * <p>Most of the SQL is portable ({@code SELECT ... WHERE id = ?}, {@code DELETE FROM t WHERE id = ?},
 * {@code ALTER TABLE t ADD COLUMN c ...}). What is not portable is:
 *
 * <ul>
 *     <li>the quoting of the identifiers (a backtick in MySQL, a double quote in PostgreSQL);</li>
 *     <li>the schema of the destination (a database in MySQL, a schema in PostgreSQL);</li>
 *     <li>the types of the columns ({@code BLOB} against {@code BYTEA}, {@code JSON} against
 *         {@code JSONB}, ...);</li>
 *     <li>the <b>upsert</b>: MySQL has {@code ON DUPLICATE KEY UPDATE}, PostgreSQL has
 *         {@code ON CONFLICT ... DO UPDATE} (and it needs the conflict target), the standard SQL
 *         has {@code MERGE};</li>
 *     <li>the way a column is widened ({@code MODIFY COLUMN} against {@code ALTER COLUMN ... TYPE}).</li>
 * </ul>
 *
 * <p>The dialect is not chosen in the configuration: it is detected from the database itself (see
 * {@link JdbcDialects}), so the same configuration works with every database.
 */
public interface JdbcDialect {

    /**
     * @return the name of the database, e.g. {@code mysql}
     */
    String name();

    /**
     * Quotes an identifier (a schema or a table name).
     *
     * @param identifier the identifier
     * @return the quoted identifier
     */
    String quote(String identifier);

    /**
     * Builds the fully qualified name of a table.
     *
     * @param schema the schema of the destination, may be empty (the table is then in the default
     *                schema of the connection)
     * @param table  the name of the table
     * @return the qualified name, quoted
     */
    String qualifiedName(String schema, String table);

    /**
     * The catalog that holds the tables of the destination (in MySQL the catalog is the database).
     *
     * @param schema the schema of the destination
     * @return the catalog, {@code null} when there is none
     */
    String catalog(String schema);

    /**
     * The schema that holds the tables of the destination (in PostgreSQL the schema is a namespace
     * inside the database).
     *
     * @param schema the schema of the destination
     * @return the schema, {@code null} when there is none
     */
    String schemaPattern(String schema);

    /**
     * The statement that creates the schema of the destination when it does not exist yet.
     *
     * @param schema the name of the schema
     * @return the statement
     */
    String createSchemaSql(String schema);

    /**
     * Tells whether the schema of the destination exists.
     *
     * <p>The sink creates the schema when it is missing, and it does <b>not</b> create it when it
     * is there already: a database that asks for the right to create a schema before it looks
     * whether the schema is there (PostgreSQL asks for the right to create a schema in the
     * database) refuses a schema that exists already when the user has no such right, and the
     * destination would break for a sink that works.
     *
     * @param connection the connection to the destination
     * @param schema     the schema of the destination
     * @return whether the schema exists
     * @throws SQLException when the database cannot be asked
     */
    default boolean schemaExists(Connection connection, String schema) throws SQLException {
        if (schema == null || schema.isBlank()) {
            // there is no schema: the tables are in the default schema of the connection
            return true;
        }
        // the schemas are in the information schema of every database: a database in MySQL, a
        // schema in PostgreSQL
        try (PreparedStatement statement =
                connection.prepareStatement("SELECT 1 FROM information_schema.schemata WHERE schema_name = ?")) {
            statement.setString(1, schema);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    /**
     * The mapper of the types of the columns.
     *
     * @return the type mapper
     */
    TypeMapper typeMapper();

    /**
     * The SQL type of a column.
     *
     * @param column the schema of the column
     * @return the type
     */
    default String columnType(ColumnSchema column) {
        return typeMapper().typeOf(column);
    }

    /**
     * The statement that creates a table.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param columns        the columns of the table
     * @param primaryKeys    the columns of the primary key
     * @return the statement
     */
    String createTableSql(String qualifiedTable, List<ColumnSchema> columns, List<String> primaryKeys);

    /**
     * The statement that adds a column to a table.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param column         the column to add
     * @return the statement
     */
    String addColumnSql(String qualifiedTable, ColumnSchema column);

    /**
     * The statement that changes the type of a column.
     *
     * <p>The nullability of the column is part of {@link ColumnSchema#nullable()}: it has to be
     * repeated, because MySQL resets the attributes that the statement does not name.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param column         the column, with its new type and its current nullability
     * @return the statement
     */
    String alterColumnTypeSql(String qualifiedTable, ColumnSchema column);

    /**
     * The statement that drops the primary key of a table.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @return the statement
     */
    String dropPrimaryKeySql(String qualifiedTable);

    /**
     * The statement that adds the primary key of a table.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param primaryKeys    the columns of the primary key
     * @return the statement
     */
    String addPrimaryKeySql(String qualifiedTable, List<String> primaryKeys);

    /**
     * The statement that adds a unique constraint to a table.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param constraint     the name of the constraint
     * @param columns        the columns of the constraint
     * @return the statement
     */
    String addUniqueSql(String qualifiedTable, String constraint, List<String> columns);

    /**
     * The statement that writes a row, overwriting it when it is there already.
     *
     * <p>The conflict target are the {@code keyColumns}: the row is identified by them, exactly
     * like the key of the message identifies it on the source.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param columns        the columns that are written, in the order of the parameters
     * @param keyColumns     the columns of the conflict target
     * @return the statement
     */
    String upsertSql(String qualifiedTable, List<String> columns, List<String> keyColumns);

    /**
     * Whether the statement of the upsert names the conflict target.
     *
     * <p>PostgreSQL ({@code ON CONFLICT (id) DO UPDATE}) and the standard SQL ({@code MERGE})
     * name it: a row that breaks another unique key of the destination is refused. MySQL does
     * not ({@code ON DUPLICATE KEY UPDATE} looks at every unique key of the table): such a row
     * overwrites the row it conflicts with, and the sink cannot use that statement when the
     * table has a unique key the conflict target does not cover.
     *
     * @return whether the statement names the conflict target
     */
    default boolean addressesConflictTarget() {
        return true;
    }

    /**
     * The statement that writes a row that is in the destination already.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param columns        the columns that are written, in the order of the parameters
     * @param keyColumns     the columns that identify the row
     * @return the statement
     */
    String updateSql(String qualifiedTable, List<String> columns, List<String> keyColumns);

    /**
     * The statement that writes a row that is not in the destination.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param columns        the columns that are written, in the order of the parameters
     * @return the statement
     */
    String insertSql(String qualifiedTable, List<String> columns);

    /**
     * The statements that rename the tables of the destination.
     *
     * <p>MySQL renames several tables in one statement, and the rename is then atomic: none of
     * the tables is renamed when one of the renames fails. PostgreSQL renames one table at a
     * time.
     *
     * @param schema  the schema of the destination
     * @param renames the tables that are renamed: the name of the table of the destination and the
     *                name it takes
     * @return the statements
     */
    List<String> renameTableSql(String schema, List<RenamePair> renames);

    /**
     * The statement that copies the rows of a table of the destination into another one.
     *
     * <p>The rows that are in the target already are <b>not</b> overwritten: the target holds the
     * rows of the new name of a table, they are the newer ones, and they win when the two tables
     * have a row with the same key.
     *
     * @param schema     the schema of the destination
     * @param target     the name of the table the rows are copied into
     * @param source     the name of the table the rows are copied from
     * @param columns    the columns that are copied (the columns the two tables have in common)
     * @param keyColumns the columns of the conflict target
     * @return the statement
     */
    String mergeRowsSql(String schema, String target, String source, List<String> columns, List<String> keyColumns);

    /**
     * The statement that tells whether a row is in the destination.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param keyColumns     the columns that identify the row
     * @return the statement
     */
    String existsSql(String qualifiedTable, List<String> keyColumns);

    /**
     * The statement that deletes a row.
     *
     * @param qualifiedTable the fully qualified name of the table
     * @param keyColumns     the columns that identify the row
     * @return the statement
     */
    String deleteSql(String qualifiedTable, List<String> keyColumns);

    /**
     * Binds a JSON document.
     *
     * @param statement the statement
     * @param index     the index of the parameter
     * @param json      the document as text
     * @throws SQLException when the parameter cannot be bound
     */
    void bindJson(PreparedStatement statement, int index, String json) throws SQLException;

    /**
     * Binds a time of the day.
     *
     * <p>The value of a {@code TIME} of MySQL can be negative and longer than a day, so the
     * databases that understand such a time get it as text and the others get it as a time of the
     * day (which then refuses the values that do not fit).
     *
     * @param statement the statement
     * @param index     the index of the parameter
     * @param text      the time as text, without the trailing {@code Z}
     * @throws SQLException when the parameter cannot be bound
     */
    void bindTime(PreparedStatement statement, int index, String text) throws SQLException;
}
