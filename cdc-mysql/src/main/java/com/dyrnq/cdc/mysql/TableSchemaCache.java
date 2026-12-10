package com.dyrnq.cdc.mysql;

import java.io.Closeable;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Table schema cache - fills in the column names / types / primary keys that the binlog
 * does not carry, using the JDBC metadata.
 *
 * <p>The TABLE_MAP event of the binlog carries the binlog type and the metadata of each column,
 * and the column names only when the source runs with {@code binlog_row_metadata=FULL}. The
 * column names, the JDBC types, the unsigned flag and the primary key columns therefore have to
 * come from {@code DatabaseMetaData} (the names of a position are taken from the binlog itself
 * when it carries them, see {@link BinlogSchema}).
 *
 * <p>After a DDL, {@link #invalidate(String, String)} must be called to invalidate the cache,
 * otherwise a newly added column is silently misaligned (see the schema guard of
 * {@link BinlogEventRouter}).
 *
 * <p>The cache is read by two threads: the thread of the binlog, and the thread of the
 * management endpoints. A JDBC connection is <b>not</b> thread safe, and the JDBC specification
 * does not guarantee it either: two threads that drive the same connection at the same time mix
 * their statements up (the result of one of them is read as the result of the other one). Every
 * use of the connection of the metadata is therefore serialized on this object - the methods that
 * read the metadata are synchronized, and the lock of the cache is the monitor of the object.
 * The cache itself is a {@link ConcurrentHashMap}, so the lookup of a cached schema does not
 * need the lock and does not slow the thread of the binlog down.
 */
public class TableSchemaCache implements Closeable {

    private static final Logger LOG = Logger.getLogger(TableSchemaCache.class.getName());

    private final String jdbcUrl;

    private final String username;

    private final String password;

    private final Map<String, TableSchema> cache = new ConcurrentHashMap<>();

    private final Map<Integer, String> collations = new ConcurrentHashMap<>();

    private volatile boolean collationsRead;

    private volatile Connection connection;

    public TableSchemaCache(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    /**
     * Gets the table schema, falling back to JDBC on a cache miss.
     *
     * <p>A cached schema is returned without the lock of the cache: the thread of the binlog
     * reads the schema of every row, and it may not wait for the thread of the management
     * endpoints. The read of the metadata on a cache miss is serialized (see {@link #load}).
     *
     * @param db    the database name
     * @param table the table name
     * @return the table schema, {@code null} when the table does not exist
     * @throws SQLException when the metadata query fails
     */
    public TableSchema get(String db, String table) throws SQLException {
        String key = db + "." + table;
        TableSchema schema = cache.get(key);
        if (schema != null) {
            return schema;
        }
        schema = load(db, table);
        if (schema == null) {
            return null;
        }
        cache.put(key, schema);
        return schema;
    }

    /**
     * Invalidates the schema cache of one table (called after a DDL).
     *
     * @param db    the database name
     * @param table the table name
     */
    public void invalidate(String db, String table) {
        cache.remove(db + "." + table);
    }

    /**
     * Clears the whole cache.
     */
    public void invalidateAll() {
        cache.clear();
    }

    /**
     * @return the number of tables currently cached
     */
    public int size() {
        return cache.size();
    }

    @Override
    public synchronized void close() {
        Connection conn = connection;
        connection = null;
        if (conn != null) {
            try {
                conn.close();
            } catch (SQLException e) {
                LOG.log(Level.WARNING, "failed to close the schema metadata connection", e);
            }
        }
    }

    /**
     * The connection to the source.
     *
     * <p>The caller has to hold the lock of the cache: the connection is shared with the other
     * threads, and it may not be used by two of them at the same time.
     *
     * @return the connection to the source
     * @throws SQLException when the source cannot be reached
     */
    synchronized Connection connection() throws SQLException {
        Connection conn = connection;
        if (conn == null || conn.isClosed() || !conn.isValid(2)) {
            // The connection that is broken is closed before it is replaced: it still holds a
            // socket (a file descriptor), and dropping it without closing it leaks one on every
            // restart of the source and on every network hiccup.
            closeQuietly(conn);
            connection = null;
            conn = open();
            connection = conn;
        }
        return conn;
    }

    /**
     * Opens a connection to the source.
     *
     * @return the connection
     * @throws SQLException when the source cannot be reached
     */
    Connection open() throws SQLException {
        return DriverManager.getConnection(jdbcUrl, username, password);
    }

    /**
     * Closes a connection that is not used any more.
     *
     * <p>A connection that cannot be closed does not stop the new one from being opened: the
     * reason why the connection is replaced is that it does not work any more.
     *
     * @param conn the connection, may be {@code null}
     */
    private static void closeQuietly(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            conn.close();
        } catch (SQLException e) {
            LOG.log(Level.FINE, "the broken connection to the source cannot be closed: " + e.getMessage());
        }
    }

    /**
     * Checks that the source still answers.
     *
     * <p>The capture uses it when the binlog stream is silent: the heartbeat of the source is
     * the proof that the connection is alive, so a silent stream means that the connection is
     * broken. The ping then tells whether the source itself is still there (the whole database
     * is gone) or only the binlog connection is broken.
     *
     * <p>The check opens its own connection and closes it: the metadata connection is shared
     * with the binlog thread, and a JDBC connection that is used by two threads at the same
     * time mixes the two statements up.
     *
     * @return {@code true} when the source answered
     */
    public boolean ping() {
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("SELECT 1")) {
            return rs.next();
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "the source does not answer: " + e.getMessage());
            return false;
        }
    }

    /**
     * Reads the schema of a table from the metadata of the source.
     *
     * <p>The method is synchronized: the connection to the source is shared with the thread of
     * the management endpoints, and it may not be used by two threads at the same time.
     *
     * @param db    the database name
     * @param table the table name
     * @return the schema, {@code null} when the table does not exist
     * @throws SQLException when the metadata query fails
     */
    private synchronized TableSchema load(String db, String table) throws SQLException {
        DatabaseMetaData meta = connection().getMetaData();
        List<ColumnMeta> columns = readColumns(meta, db, table);
        if (columns.isEmpty()) {
            return null;
        }
        columns.sort(Comparator.comparingInt(ColumnMeta::getOrdinal));
        List<String> primaryKeys = readPrimaryKeys(meta, db, table);
        markPrimaryKeys(columns, primaryKeys);
        return new TableSchema(db, table, columns, primaryKeys);
    }

    /**
     * Writes the primary key ordinal back into the column definitions
     * ({@code KEY_SEQ} starts at 1, 0 means it is not a primary key).
     *
     * @param columns     the column definitions
     * @param primaryKeys the primary key column names, ordered by KEY_SEQ
     */
    private void markPrimaryKeys(List<ColumnMeta> columns, List<String> primaryKeys) {
        for (int i = 0; i < primaryKeys.size(); i++) {
            String name = primaryKeys.get(i);
            for (ColumnMeta column : columns) {
                if (name.equals(column.getName())) {
                    column.setPkOrdinal(i + 1);
                }
            }
        }
    }

    private List<ColumnMeta> readColumns(DatabaseMetaData meta, String db, String table) throws SQLException {
        List<ColumnMeta> columns = new ArrayList<>();
        collectColumns(meta, db, null, db, table, columns);
        if (columns.isEmpty()) {
            // A few drivers / versions are stricter about the distinction between catalog and
            // schema, so try once more
            collectColumns(meta, null, db, db, table, columns);
        }
        if (!columns.isEmpty()) {
            // The JDBC getColumns() has no COLUMN_TYPE column, the candidate values of ENUM/SET
            // and the unsigned flag all have to be filled in from information_schema
            Map<String, ColumnDetail> details = readColumnDetails(db, table);
            for (ColumnMeta column : columns) {
                ColumnDetail detail = details.get(column.getName().toLowerCase(Locale.ROOT));
                if (detail != null) {
                    applyColumnType(column, detail.columnType());
                    applyColumnDetail(column, detail);
                }
            }
            reportCharsets(db, table, columns);
        }
        return columns;
    }

    /**
     * Says which columns of a table are not in UTF-8.
     *
     * <p>The text of such a column is decoded with the charset of the column and lands in the
     * destination as UTF-8: the characters are the ones that were written, but the destination
     * does not sort them the way the source does. A charset that the JVM does not know is worse:
     * the text is decoded as UTF-8 and the characters that are not valid UTF-8 are lost.
     *
     * @param db      the database name
     * @param table   the table name
     * @param columns the columns of the table
     */
    private void reportCharsets(String db, String table, List<ColumnMeta> columns) {
        for (ColumnMeta column : columns) {
            String charset = column.getCharset();
            if (charset.isEmpty() || MySqlCharsets.isUtf8(charset)) {
                continue;
            }
            if (!MySqlCharsets.isKnown(charset)) {
                LOG.log(
                        Level.WARNING,
                        "the charset " + charset + " of the column " + db + "." + table + "." + column.getName()
                                + " is not known to the JVM: the text of that column is decoded as UTF-8 and it may be mangled");
            } else {
                LOG.log(
                        Level.INFO,
                        "the text of the column " + db + "." + table + "." + column.getName() + " is in " + charset
                                + ": it is decoded with that charset and it lands in the destination as UTF-8");
            }
        }
    }

    /**
     * Reads the details of the columns from information_schema.
     *
     * <p>{@code DatabaseMetaData.getColumns()} only gives {@code TYPE_NAME} (for instance "ENUM",
     * "INT"), not the parameterized {@code COLUMN_TYPE}
     * (for instance "enum('new','paid')", "int(11) unsigned"); and it says nothing about the
     * size of the column and about whether it accepts nulls - all of that is read here, in one
     * query, so that the schema header of the capture can carry it.
     *
     * @param db    the database name
     * @param table the table name
     * @return the column name (lower case) to its details
     */
    private synchronized Map<String, ColumnDetail> readColumnDetails(String db, String table) throws SQLException {
        Map<String, ColumnDetail> details = new TreeMap<>();
        String sql = "SELECT COLUMN_NAME, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, "
                + "NUMERIC_SCALE, DATETIME_PRECISION, IS_NULLABLE, CHARACTER_SET_NAME "
                + "FROM information_schema.columns "
                + "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
        try (PreparedStatement ps = connection().prepareStatement(sql)) {
            ps.setString(1, db);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    details.put(
                            rs.getString(1).toLowerCase(Locale.ROOT),
                            new ColumnDetail(
                                    rs.getString(2),
                                    rs.getLong(3),
                                    rs.getLong(4),
                                    rs.getLong(5),
                                    rs.getLong(6),
                                    !"NO".equalsIgnoreCase(rs.getString(7)),
                                    rs.getString(8)));
                }
            }
        }
        return details;
    }

    /**
     * The name of the charset of a collation.
     *
     * <p>The binlog carries the <b>collation id</b> of every column, not the name of its
     * charset: the ids are the ones of {@code information_schema.collations}, so the source is
     * asked which charset a collation belongs to. The table is read once and kept.
     *
     * @param collationId the id of the collation
     * @return the name of the charset of that collation, {@code null} when the source does not
     *         know that id
     */
    public String charsetOf(int collationId) {
        if (!collationsRead) {
            readCollations();
        }
        return collations.get(collationId);
    }

    /**
     * Reads the collations of the source (the id of every collation and the name of its charset).
     *
     * <p>The method is synchronized: the connection to the source is shared with the thread of
     * the management endpoints, and it may not be used by two threads at the same time.
     */
    private synchronized void readCollations() {
        String sql = "SELECT ID, CHARACTER_SET_NAME FROM information_schema.collations";
        try (PreparedStatement ps = connection().prepareStatement(sql);
                ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                collations.put(rs.getInt(1), rs.getString(2));
            }
            collationsRead = true;
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "the collations of the source cannot be read: " + e.getMessage());
        }
    }

    /**
     * The details of a column read from information_schema.
     *
     * @param columnType        the full type definition of the column
     * @param charMaxLength     the length of a text column (0 when there is none)
     * @param numericPrecision  the precision of a decimal column (0 when there is none)
     * @param numericScale      the scale of a decimal column (0 when there is none)
     * @param datetimePrecision the fractional seconds of a temporal column (0 when there are none)
     * @param nullable          whether the column accepts nulls
     * @param charset           the charset of the column as MySQL names it ({@code utf8mb4},
     *                          {@code gbk}, ...), {@code null} when the column has no charset
     *                          (a number, a date)
     */
    private record ColumnDetail(
            String columnType,
            long charMaxLength,
            long numericPrecision,
            long numericScale,
            long datetimePrecision,
            boolean nullable,
            String charset) {}

    private void collectColumns(
            DatabaseMetaData meta, String catalog, String schemaPattern, String db, String table, List<ColumnMeta> out)
            throws SQLException {
        try (ResultSet rs = meta.getColumns(catalog, schemaPattern, table, "%")) {
            while (rs.next()) {
                if (!belongsTo(rs, db, table)) {
                    // the name of the table of getColumns() is a pattern: the columns of the
                    // other tables came back as well
                    continue;
                }
                out.add(toColumnMeta(rs));
            }
        }
    }

    /**
     * Whether a row of the metadata of the database belongs to the table that was asked for.
     *
     * <p>The name of the table of {@code DatabaseMetaData.getColumns()} and of
     * {@code DatabaseMetaData.getPrimaryKeys()} is a <b>pattern</b>, not a name: the driver of
     * MySQL puts it in a {@code LIKE}, so the {@code _} of a table name is a wildcard (the
     * {@code %} is one too) and the columns of the other tables come back as well. The driver
     * also ignores the schema of the pattern, so the table of the same name in another database
     * comes back too. The schema of another table must never be the schema of this one: the rows
     * are decoded against the columns of the schema, and the wrong columns are the wrong values.
     *
     * @param rs    the row of the metadata
     * @param db    the database of the table
     * @param table the table
     * @return whether the row belongs to that table of that database
     */
    private static boolean belongsTo(ResultSet rs, String db, String table) throws SQLException {
        String name = rs.getString("TABLE_NAME");
        if (name != null && !name.equals(table)) {
            return false;
        }
        if (db == null || db.isEmpty()) {
            return true;
        }
        String catalog = rs.getString("TABLE_CAT");
        if (db.equals(catalog)) {
            return true;
        }
        // a driver that tells the database in the schema and not in the catalog
        return db.equals(rs.getString("TABLE_SCHEM"));
    }

    private ColumnMeta toColumnMeta(ResultSet rs) throws SQLException {
        ColumnMeta column = new ColumnMeta();
        column.setName(rs.getString("COLUMN_NAME"));
        column.setOrdinal(rs.getInt("ORDINAL_POSITION"));
        column.setJdbcType(rs.getInt("DATA_TYPE"));
        column.setTypeName(rs.getString("TYPE_NAME"));
        applyColumnType(column, column.getTypeName());
        return column;
    }

    /**
     * Uses the full type definition of the column to fill in the unsigned flag,
     * the ENUM/SET candidate values and the binary flag.
     *
     * @param column     the column metadata
     * @param columnType the COLUMN_TYPE (of the form {@code enum('a','b')}, {@code int(11) unsigned})
     */
    private void applyColumnType(ColumnMeta column, String columnType) {
        if (columnType == null) {
            return;
        }
        String lower = columnType.toLowerCase(Locale.ROOT);
        column.setUnsigned(lower.contains("unsigned"));
        column.setBinary(isBinaryType(column.getJdbcType()) || isBinaryTypeName(column.getTypeName()));
        column.setEnumValues(parseEnumValues(columnType));
        if (lower.startsWith("enum")) {
            column.setKind(ColumnMeta.Kind.ENUM);
        } else if (lower.startsWith("set")) {
            column.setKind(ColumnMeta.Kind.SET);
        }
    }

    /**
     * Fills in the size of the column and whether it accepts nulls.
     *
     * <p>Only the parameters that belong to the type family of the column are taken:
     * the {@code NUMERIC_PRECISION} of an {@code INT} is its display width (10) and not a
     * decimal precision, and the {@code DATETIME_PRECISION} of a {@code DATE} is always 0.
     *
     * @param column the column metadata
     * @param detail the details read from information_schema
     */
    private void applyColumnDetail(ColumnMeta column, ColumnDetail detail) {
        column.setColumnType(detail.columnType());
        column.setNullable(detail.nullable());
        column.setCharset(detail.charset());
        switch (ColumnTypes.family(column)) {
            case ColumnSchema.CHAR:
            case ColumnSchema.VARCHAR:
            case ColumnSchema.TEXT:
            case ColumnSchema.BLOB:
                column.setLength(
                        detail.charMaxLength() > 0
                                ? (int) detail.charMaxLength()
                                : ColumnTypes.parseLength(detail.columnType()));
                break;
            case ColumnSchema.DECIMAL:
                column.setPrecision(
                        detail.numericPrecision() > 0
                                ? (int) detail.numericPrecision()
                                : ColumnTypes.parsePrecision(detail.columnType()));
                column.setScale(
                        detail.numericScale() > 0
                                ? (int) detail.numericScale()
                                : ColumnTypes.parseScale(detail.columnType()));
                break;
            case ColumnSchema.DATETIME:
            case ColumnSchema.TIME:
                column.setFsp(
                        detail.datetimePrecision() > 0
                                ? (int) detail.datetimePrecision()
                                : ColumnTypes.parseFsp(detail.columnType()));
                break;
            default:
                break;
        }
    }

    private List<String> readPrimaryKeys(DatabaseMetaData meta, String db, String table) throws SQLException {
        Map<Short, String> keys = new TreeMap<>();
        try (ResultSet rs = meta.getPrimaryKeys(db, null, table)) {
            collectPrimaryKeys(rs, keys, db, table);
        }
        if (keys.isEmpty()) {
            try (ResultSet rs = meta.getPrimaryKeys(null, db, table)) {
                collectPrimaryKeys(rs, keys, db, table);
            }
        }
        return new ArrayList<>(keys.values());
    }

    private void collectPrimaryKeys(ResultSet rs, Map<Short, String> keys, String db, String table)
            throws SQLException {
        while (rs.next()) {
            if (!belongsTo(rs, db, table)) {
                // the name of the table of getPrimaryKeys() is a pattern too
                continue;
            }
            keys.put(rs.getShort("KEY_SEQ"), rs.getString("COLUMN_NAME"));
        }
    }

    /**
     * Whether a JDBC type is binary.
     *
     * @param jdbcType the JDBC type
     * @return whether it is binary
     */
    static boolean isBinaryType(int jdbcType) {
        switch (jdbcType) {
            case java.sql.Types.BINARY:
            case java.sql.Types.VARBINARY:
            case java.sql.Types.LONGVARBINARY:
            case java.sql.Types.BLOB:
            case java.sql.Types.BIT:
                return true;
            default:
                return false;
        }
    }

    /**
     * Whether the type reported under the column name is handled as binary.
     *
     * <p>A MySQL {@code JSON} column is a blob in the binlog (the connector decodes it into
     * a {@code byte[]}) and the contract requires it to be rendered as base64; but Connector/J
     * reports it as {@code LONGVARCHAR}, so it can only be decided by the type name.
     *
     * @param typeName the type name
     * @return whether it is binary
     */
    static boolean isBinaryTypeName(String typeName) {
        if (typeName == null) {
            return false;
        }
        String lower = typeName.toLowerCase(Locale.ROOT);
        return lower.equals("json") || lower.equals("bit") || lower.startsWith("geometry");
    }

    /**
     * Parses the candidate values of an ENUM / SET.
     *
     * <p>The MySQL {@code COLUMN_TYPE} looks like {@code enum('a','b''c')}, {@code set('x','y')}.
     *
     * @param columnType the COLUMN_TYPE
     * @return the candidate values, an empty list when it is not an enum type
     */
    static List<String> parseEnumValues(String columnType) {
        List<String> values = new ArrayList<>();
        if (columnType == null) {
            return values;
        }
        String lower = columnType.toLowerCase(Locale.ROOT);
        if (!lower.startsWith("enum") && !lower.startsWith("set")) {
            return values;
        }
        int open = columnType.indexOf('(');
        int close = columnType.lastIndexOf(')');
        if (open < 0 || close <= open) {
            return values;
        }
        String body = columnType.substring(open + 1, close);
        StringBuilder current = new StringBuilder();
        boolean inQuote = false;
        // The value of the candidate comes from a quoted literal: the spaces that are inside the
        // quotes are part of it (MySQL keeps them), the ones that are outside are decoration
        boolean quoted = false;
        // The previous candidate value is already closed (a closing quote was seen),
        // waiting for the separator or the end
        boolean closed = false;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (inQuote) {
                if (c == '\\' && i + 1 < body.length()) {
                    current.append(decodeEscape(body.charAt(++i)));
                    continue;
                }
                if (c == '\'') {
                    // MySQL uses two single quotes to represent one single quote
                    if (i + 1 < body.length() && body.charAt(i + 1) == '\'') {
                        current.append('\'');
                        i++;
                        continue;
                    }
                    inQuote = false;
                    closed = true;
                    continue;
                }
                current.append(c);
                continue;
            }
            if (c == '\'') {
                inQuote = true;
                quoted = true;
                // what is written before the opening quote is not part of the value
                current.setLength(0);
                continue;
            }
            if (c == ',') {
                values.add(candidate(current, quoted));
                current.setLength(0);
                quoted = false;
                closed = false;
                continue;
            }
            if (quoted) {
                // the value is closed: what is written outside the quotes is not part of it
                continue;
            }
            current.append(c);
        }
        if (closed || current.length() > 0) {
            values.add(candidate(current, quoted));
        }
        return values;
    }

    /**
     * Decodes the escaped character of a MySQL string literal.
     *
     * <p>The {@code COLUMN_TYPE} of an ENUM / SET writes the control characters of a candidate
     * value in the C style ({@code \n} for the line feed, {@code \r} for the carriage return,
     * {@code \0} for the NUL, ...), so they have to be decoded: otherwise the candidate value
     * that reaches the destination is not the one the source holds. The backslash of an escape
     * sequence that MySQL does not know is dropped and the character that follows it is kept,
     * which is what MySQL does with the string literals too.
     *
     * @param escaped the character that follows the backslash
     * @return the character the escape sequence stands for
     */
    private static char decodeEscape(char escaped) {
        switch (escaped) {
            case '0':
                return '\0';
            case 'b':
                return '\b';
            case 'n':
                return '\n';
            case 'r':
                return '\r';
            case 't':
                return '\t';
            case 'Z':
                return '\032';
            default:
                // '\\', '\'' and '"' stand for themselves, and an unknown escape keeps the
                // character without its backslash
                return escaped;
        }
    }

    /**
     * The candidate value of an ENUM / SET.
     *
     * <p>When the value comes from a quoted literal, the spaces that are inside the quotes are
     * part of it: MySQL keeps them ({@code ENUM(' new ')} holds the value {@code " new"}), so
     * they have to reach the destination as they are. When it does not, the spaces around it are
     * only the decoration of the type.
     *
     * @param value  the text of the candidate
     * @param quoted whether the value comes from a quoted literal
     * @return the candidate value
     */
    private static String candidate(StringBuilder value, boolean quoted) {
        return quoted ? value.toString() : value.toString().trim();
    }
}
