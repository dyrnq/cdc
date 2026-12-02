package com.dyrnq.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The table of the destination: its columns and its primary key, as the database knows them.
 *
 * <p>It is the model the sink works with:
 * <ul>
 *     <li>the columns that are missing are added ({@code schema-evolution=basic});</li>
 *     <li>the columns whose type is too narrow are widened, the ones that cannot be widened
 *         safely are left alone (with a warning);</li>
 *     <li>the primary key is the conflict target of the upsert.</li>
 * </ul>
 */
public class DestTable {

    private final String schema;

    private final String table;

    private final String qualifiedName;

    private final List<ColumnSchema> columns;

    private final List<String> primaryKeys;

    private final Map<String, ColumnSchema> byName;

    private final Set<String> uniqueColumns;

    DestTable(
            String schema,
            String table,
            String qualifiedName,
            List<ColumnSchema> columns,
            List<String> primaryKeys,
            Set<String> uniqueColumns) {
        this.schema = schema;
        this.table = table;
        this.qualifiedName = qualifiedName;
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        this.primaryKeys = Collections.unmodifiableList(new ArrayList<>(primaryKeys));
        Map<String, ColumnSchema> index = new LinkedHashMap<>();
        for (ColumnSchema column : this.columns) {
            index.put(column.name().toLowerCase(Locale.ROOT), column);
        }
        this.byName = Collections.unmodifiableMap(index);
        Set<String> unique = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        unique.addAll(uniqueColumns);
        this.uniqueColumns = Collections.unmodifiableSet(unique);
    }

    /**
     * Reads the table of the destination out of the metadata of the database.
     *
     * @param connection the connection to the destination
     * @param dialect    the dialect of the destination
     * @param schema     the schema of the destination, may be empty
     * @param table      the name of the table
     * @return the table, {@code null} when it does not exist
     * @throws SQLException when the metadata cannot be read
     */
    public static DestTable read(Connection connection, JdbcDialect dialect, String schema, String table)
            throws SQLException {
        DatabaseMetaData meta = connection.getMetaData();
        String catalog = dialect.catalog(schema);
        String schemaPattern = dialect.schemaPattern(schema);
        if (!exists(meta, catalog, schemaPattern, table)) {
            return null;
        }
        Map<Integer, ColumnSchema> ordered = new TreeMap<>();
        try (ResultSet rs = meta.getColumns(catalog, schemaPattern, table, "%")) {
            while (rs.next()) {
                ordered.put(rs.getInt("ORDINAL_POSITION"), toColumn(rs));
            }
        }
        List<ColumnSchema> columns = new ArrayList<>(ordered.values());
        List<String> primaryKeys = new ArrayList<>();
        Map<Short, String> keys = new TreeMap<>();
        try (ResultSet rs = meta.getPrimaryKeys(catalog, schemaPattern, table)) {
            while (rs.next()) {
                keys.put(rs.getShort("KEY_SEQ"), rs.getString("COLUMN_NAME"));
            }
        }
        primaryKeys.addAll(keys.values());
        Set<String> unique = uniqueColumns(meta, catalog, schemaPattern, table);
        return new DestTable(schema, table, dialect.qualifiedName(schema, table), columns, primaryKeys, unique);
    }

    /**
     * Reads the columns the unique indexes of the table are built on.
     *
     * <p>Only the first column of an index is kept: a unique index on {@code (a, b)} does not
     * make {@code b} unique on its own.
     *
     * @param meta          the metadata of the database
     * @param catalog       the catalog of the schema
     * @param schemaPattern the schema of the tables
     * @param table         the name of the table
     * @return the names of the columns, without regard to the case
     * @throws SQLException when the metadata cannot be read
     */
    private static Set<String> uniqueColumns(DatabaseMetaData meta, String catalog, String schemaPattern, String table)
            throws SQLException {
        Set<String> columns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> first = new TreeMap<>();
        try (ResultSet rs = meta.getIndexInfo(catalog, schemaPattern, table, false, false)) {
            while (rs.next()) {
                if (rs.getShort("TYPE") == DatabaseMetaData.tableIndexStatistic) {
                    continue;
                }
                if (rs.getBoolean("NON_UNIQUE")) {
                    continue;
                }
                String index = rs.getString("INDEX_NAME");
                String column = rs.getString("COLUMN_NAME");
                if (index == null || column == null || rs.getShort("ORDINAL_POSITION") != 1) {
                    continue;
                }
                first.putIfAbsent(index, column);
            }
        }
        columns.addAll(first.values());
        return columns;
    }

    /**
     * Whether the table exists.
     *
     * @param meta           the metadata of the database
     * @param catalog        the catalog of the schema
     * @param schemaPattern  the schema of the tables
     * @param table          the name of the table
     * @return whether the table exists
     * @throws SQLException when the metadata cannot be read
     */
    private static boolean exists(DatabaseMetaData meta, String catalog, String schemaPattern, String table)
            throws SQLException {
        try (ResultSet rs = meta.getTables(catalog, schemaPattern, table, new String[] {"TABLE"})) {
            while (rs.next()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reads one column out of the metadata.
     *
     * @param rs the result set of the metadata
     * @return the schema of the column
     * @throws SQLException when the metadata cannot be read
     */
    private static ColumnSchema toColumn(ResultSet rs) throws SQLException {
        String name = rs.getString("COLUMN_NAME");
        String typeName = rs.getString("TYPE_NAME");
        int jdbcType = rs.getInt("DATA_TYPE");
        long size = rs.getLong("COLUMN_SIZE");
        int digits = rs.getInt("DECIMAL_DIGITS");
        // the flag has to be read right after the value: the next read would change it
        boolean digitsUnknown = rs.wasNull();
        boolean nullable = rs.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls;
        String family = TargetTypes.family(typeName, jdbcType);
        // MySQL names its unsigned columns in the type of the column
        boolean unsigned = typeName != null && typeName.toLowerCase(Locale.ROOT).contains("unsigned");
        int length = 0;
        int precision = 0;
        int scale = 0;
        int fsp = 0;
        switch (family) {
            case ColumnSchema.CHAR:
            case ColumnSchema.VARCHAR:
            case ColumnSchema.TEXT:
            case ColumnSchema.BLOB:
                length = (int) Math.min(size, Integer.MAX_VALUE);
                break;
            case ColumnSchema.DECIMAL:
                precision = (int) Math.min(size, Integer.MAX_VALUE);
                scale = Math.max(0, digits);
                break;
            case ColumnSchema.DATETIME:
            case ColumnSchema.TIME:
                fsp = temporalPrecision(family, size, digits, digitsUnknown);
                break;
            default:
                break;
        }
        return new ColumnSchema(name, family, length, precision, scale, fsp, nullable, false, unsigned);
    }

    /**
     * The number of the fractional seconds of a temporal column.
     *
     * <p>Most of the databases report it in {@code DECIMAL_DIGITS}; MySQL does not: it reports
     * the length of the text of the value instead (19 characters for a DATETIME without fractional
     * seconds, 8 for a TIME, plus a dot and the fractional digits).
     *
     * @param family       the family of the column
     * @param size         the size of the column, as the database reports it
     * @param digits       the fractional digits, as the database reports them
     * @param digitsUnknown whether the database reports the fractional digits at all
     * @return the number of the fractional seconds
     */
    static int temporalPrecision(String family, long size, int digits, boolean digitsUnknown) {
        if (!digitsUnknown) {
            return Math.max(0, digits);
        }
        int base = ColumnSchema.TIME.equals(family) ? 8 : 19;
        long precision = size - base - 1;
        return precision > 0 ? (int) precision : 0;
    }

    /**
     * @return the schema of the destination
     */
    public String schema() {
        return schema;
    }

    /**
     * @return the name of the table
     */
    public String table() {
        return table;
    }

    /**
     * @return the fully qualified name of the table, quoted
     */
    public String qualifiedName() {
        return qualifiedName;
    }

    /**
     * @return the columns of the table, in the order of the database
     */
    public List<ColumnSchema> columns() {
        return columns;
    }

    /**
     * @return the columns of the primary key, in the order of the key
     */
    public List<String> primaryKeys() {
        return primaryKeys;
    }

    /**
     * Looks a column up by its name (the name is compared without regard to the case).
     *
     * @param name the name of the column
     * @return the schema of the column, {@code null} when the table has no such column
     */
    public ColumnSchema column(String name) {
        if (name == null) {
            return null;
        }
        return byName.get(name.toLowerCase(Locale.ROOT));
    }

    /**
     * @return whether the table has a primary key
     */
    public boolean hasPrimaryKey() {
        return !primaryKeys.isEmpty();
    }

    /**
     * Whether a unique index of the table is built on a column.
     *
     * <p>The primary key is a unique index as well, so a table whose primary key is the column
     * answers {@code true}.
     *
     * @param column the name of the column
     * @return whether the column is unique
     */
    public boolean hasUniqueOn(String column) {
        return column != null && uniqueColumns.contains(column);
    }
}
