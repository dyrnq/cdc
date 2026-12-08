package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of {@link TableSchemaCache}.
 *
 * <p>The pure function parts (the ENUM/SET parsing, the binary type detection) always run;
 * the parts that need a real MySQL are skipped automatically when the local MySQL is unavailable.
 */
class TableSchemaCacheTest {

    private static final String HOST = "127.0.0.1";

    private static final int PORT = 3306;

    private static final String USER = "root";

    private static final String PASSWORD = "root";

    private static final String DB = "cdc_test";

    private static final String TABLE = "t_schema";

    private static final String CHARSET_TABLE = "t_charset";

    /**
     * A table whose ENUM holds the characters that MySQL escapes in the {@code COLUMN_TYPE}.
     */
    private static final String ESCAPE_TABLE = "t_enum_escapes";

    /**
     * A table whose name holds a {@code _}: the name is a pattern for the JDBC metadata, so the
     * columns of {@link #POLLUTED_BY} come back with it.
     */
    private static final String POLLUTED_TABLE = "t_polluted";

    private static final String POLLUTED_BY = "txpolluted";

    private static Connection admin;

    @BeforeAll
    static void setUp() {
        try {
            admin = DriverManager.getConnection(
                    "jdbc:mysql://" + HOST + ":" + PORT + "/?useSSL=false&allowPublicKeyRetrieval=true",
                    USER,
                    PASSWORD);
        } catch (SQLException e) {
            admin = null;
        }
        if (admin == null) {
            return;
        }
        try (Statement st = admin.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS " + DB);
            st.execute("CREATE DATABASE " + DB);
            st.execute("USE " + DB);
            st.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT, "
                    + "order_no VARCHAR(64) NOT NULL, "
                    + "amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000, "
                    + "qty INT NOT NULL DEFAULT 0, "
                    + "born_at DATETIME(3) NULL, "
                    + "pay_date DATE NULL, "
                    + "biz_time TIME(3) NULL, "
                    + "payload VARBINARY(64) NULL, "
                    + "note TEXT NULL, "
                    + "status ENUM('new','paid','done') NOT NULL DEFAULT 'new', "
                    + "tags SET('a','b','c') NULL, "
                    + "PRIMARY KEY(id), UNIQUE KEY uk_order_no(order_no)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
            st.execute("CREATE TABLE " + CHARSET_TABLE + " ("
                    + "id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT, "
                    + "txt VARCHAR(64) CHARACTER SET gbk NULL, "
                    + "lat VARCHAR(64) CHARACTER SET latin1 NULL, "
                    + "utf VARCHAR(64) CHARACTER SET utf8mb4 NULL, "
                    + "qty INT NOT NULL DEFAULT 0, "
                    + "PRIMARY KEY(id)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
            // the candidate values hold the characters that MySQL escapes in the COLUMN_TYPE:
            // a line feed, a carriage return, a NUL, a backslash, a double quote and a
            // single quote
            st.execute("CREATE TABLE " + ESCAPE_TABLE + " ("
                    + "id BIGINT NOT NULL, "
                    + "e ENUM('line1\\nline2','a\\\\b','x\"y','q''r','cr\\rhere','nul\\0here') NOT NULL, "
                    + "PRIMARY KEY(id)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
            st.execute("CREATE TABLE " + POLLUTED_TABLE + " ("
                    + "id BIGINT NOT NULL, "
                    + "note VARCHAR(32) NULL, "
                    + "PRIMARY KEY(id)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
            st.execute("CREATE TABLE " + POLLUTED_BY + " ("
                    + "code VARCHAR(16) NOT NULL, "
                    + "extra INT NULL, "
                    + "PRIMARY KEY(code)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
        } catch (SQLException e) {
            admin = null;
        }
    }

    @AfterAll
    static void tearDown() {
        if (admin != null) {
            try (Statement st = admin.createStatement()) {
                st.execute("DROP DATABASE IF EXISTS " + DB);
            } catch (SQLException ignored) {
                // test environment cleanup, a failure does not matter
            }
            try {
                admin.close();
            } catch (SQLException ignored) {
                // ignore
            }
        }
    }

    private static String url() {
        return "jdbc:mysql://" + HOST + ":" + PORT + "/" + DB
                + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8";
    }

    // ------------------------------------------------------------------
    // Pure functions
    // ------------------------------------------------------------------

    @Test
    @DisplayName("parses the ENUM candidate values")
    void parseEnum() {
        assertEquals(List.of("new", "paid", "done"), TableSchemaCache.parseEnumValues("enum('new','paid','done')"));
    }

    @Test
    @DisplayName("parses the SET candidate values")
    void parseSet() {
        assertEquals(List.of("a", "b", "c"), TableSchemaCache.parseEnumValues("set('a','b','c')"));
    }

    @Test
    @DisplayName("the escaped single quotes inside an ENUM")
    void parseEnumEscapedQuote() {
        assertEquals(List.of("a'b", "c"), TableSchemaCache.parseEnumValues("enum('a''b','c')"));
        assertEquals(List.of("a'b", "c"), TableSchemaCache.parseEnumValues("enum('a\\'b','c')"));
    }

    @Test
    @DisplayName("the escaped characters of an ENUM are decoded")
    void parseEnumEscapes() {
        // the COLUMN_TYPE that the JDBC gives back for
        // ENUM('line1\nline2','a\\b','x"y','q''r') - the "\n" is the two characters
        // (a backslash and an n) and it stands for a line feed
        assertEquals(
                List.of("line1\nline2", "a\\b", "x\"y", "q'r"),
                TableSchemaCache.parseEnumValues("enum('line1\\nline2','a\\\\b','x\"y','q''r')"));
    }

    @Test
    @DisplayName("the control characters of an ENUM are decoded")
    void parseEnumControlEscapes() {
        assertEquals(
                List.of("cr\rhere", "nul\0here", "tab\there", "bs\bhere", "ctl\032here"),
                TableSchemaCache.parseEnumValues(
                        "enum('cr\\rhere','nul\\0here','tab\\there','bs\\bhere','ctl\\Zhere')"));
        // the double quote stands for itself
        assertEquals(List.of("x\"y"), TableSchemaCache.parseEnumValues("enum('x\\\"y')"));
        // an escape that MySQL does not know keeps the character without its backslash
        assertEquals(List.of("q"), TableSchemaCache.parseEnumValues("enum('\\q')"));
    }

    @Test
    @DisplayName("the spaces inside the quotes of an ENUM belong to the value")
    void parseEnumWithSpacesInsideTheQuotes() {
        // MySQL keeps the leading space of a candidate value: the value of ENUM(' new ') is
        // " new", and the value that reaches the destination has to be that one
        assertEquals(List.of(" new", "paid"), TableSchemaCache.parseEnumValues("enum(' new','paid')"));
        assertEquals(List.of(" x", "y"), TableSchemaCache.parseEnumValues("set(' x','y')"));
    }

    @Test
    @DisplayName("the spaces outside the quotes are only the decoration of the type")
    void parseEnumWithSpacesOutsideTheQuotes() {
        assertEquals(List.of("a", "b"), TableSchemaCache.parseEnumValues("enum('a', 'b')"));
        assertEquals(List.of("a", "b"), TableSchemaCache.parseEnumValues("enum( 'a' , 'b' )"));
    }

    @Test
    @DisplayName("a non enum type returns an empty list")
    void parseEnumNonEnum() {
        assertTrue(TableSchemaCache.parseEnumValues("int(11)").isEmpty());
        assertTrue(TableSchemaCache.parseEnumValues(null).isEmpty());
    }

    @Test
    @DisplayName("the binary type detection")
    void binaryTypes() {
        assertTrue(TableSchemaCache.isBinaryType(Types.BINARY));
        assertTrue(TableSchemaCache.isBinaryType(Types.VARBINARY));
        assertTrue(TableSchemaCache.isBinaryType(Types.LONGVARBINARY));
        assertTrue(TableSchemaCache.isBinaryType(Types.BLOB));
        assertTrue(TableSchemaCache.isBinaryType(Types.BIT));
        assertFalse(TableSchemaCache.isBinaryType(Types.VARCHAR));
        assertFalse(TableSchemaCache.isBinaryType(Types.LONGVARCHAR));
        assertFalse(TableSchemaCache.isBinaryType(Types.DECIMAL));
    }

    @Test
    @DisplayName("the binary detection by the type name (JSON / BIT / GEOMETRY)")
    void binaryTypeNames() {
        assertTrue(TableSchemaCache.isBinaryTypeName("JSON"));
        assertTrue(TableSchemaCache.isBinaryTypeName("BIT"));
        assertTrue(TableSchemaCache.isBinaryTypeName("geometry"));
        assertFalse(TableSchemaCache.isBinaryTypeName("VARCHAR"));
        assertFalse(TableSchemaCache.isBinaryTypeName(null));
    }

    // ------------------------------------------------------------------
    // Requires a real MySQL
    // ------------------------------------------------------------------

    /**
     * Gets the column definition by the column name.
     *
     * @param schema the table schema
     * @param name   the column name
     * @return the column definition
     */
    private static ColumnMeta column(TableSchema schema, String name) {
        return schema.getColumns().stream()
                .filter(c -> name.equals(c.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no such column: " + name));
    }

    @Test
    @DisplayName("reads the column names, the types and the primary key from the JDBC metadata")
    void loadsSchema() throws SQLException {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache = new TableSchemaCache(url(), USER, PASSWORD)) {
            TableSchema schema = cache.get(DB, TABLE);
            assertNotNull(schema);
            assertEquals(11, schema.size());
            assertEquals("id", schema.column(0).getName());
            assertEquals("order_no", schema.column(1).getName());
            assertEquals("note", column(schema, "note").getName());

            // BIGINT UNSIGNED
            assertTrue(schema.column(0).isUnsigned());
            assertEquals(Types.BIGINT, schema.column(0).getJdbcType());

            // VARBINARY is a binary column
            assertTrue(column(schema, "payload").isBinary());
            assertFalse(column(schema, "order_no").isBinary());

            // ENUM / SET - the candidate values can only come from the COLUMN_TYPE of
            // information_schema
            assertEquals(ColumnMeta.Kind.ENUM, column(schema, "status").getKind());
            assertEquals(
                    List.of("new", "paid", "done"), column(schema, "status").getEnumValues());
            assertEquals(ColumnMeta.Kind.SET, column(schema, "tags").getKind());
            assertEquals(List.of("a", "b", "c"), column(schema, "tags").getEnumValues());

            // The primary key
            assertEquals(List.of("id"), schema.getPrimaryKeys());
            assertTrue(schema.column(0).isPrimaryKey());

            // a cache hit
            assertEquals(1, cache.size());
            cache.get(DB, TABLE);
            assertEquals(1, cache.size());
        }
    }

    @Test
    @DisplayName(
            "the name of the table of the JDBC metadata is a pattern: the columns of the other tables are not read")
    void doesNotMixTheColumnsOfAnotherTable() throws SQLException {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache = new TableSchemaCache(url(), USER, PASSWORD)) {
            // the name of the table holds a "_", which is a wildcard of the pattern of the JDBC
            // metadata: the columns of "txpolluted" came back with the ones of "t_polluted"
            TableSchema schema = cache.get(DB, POLLUTED_TABLE);
            assertNotNull(schema);
            assertEquals(2, schema.size(), "the columns of another table came back: " + schema.getColumns());
            assertEquals("id", schema.column(0).getName());
            assertEquals("note", schema.column(1).getName());
            assertEquals(List.of("id"), schema.getPrimaryKeys(), "the primary key of another table came back");
        }
    }

    @Test
    @DisplayName("the candidate values of an ENUM that holds the control characters are read as they are")
    void readsTheEnumCandidateValuesWithControlCharacters() throws SQLException {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache = new TableSchemaCache(url(), USER, PASSWORD)) {
            TableSchema schema = cache.get(DB, ESCAPE_TABLE);
            assertNotNull(schema);
            // the COLUMN_TYPE of the source escapes these characters, they have to be decoded
            // before they can be used
            assertEquals(
                    List.of("line1\nline2", "a\\b", "x\"y", "q'r", "cr\rhere", "nul\0here"),
                    column(schema, "e").getEnumValues());
        }
    }

    @Test
    @DisplayName("the charset of every column is read from the source")
    void theCharsetsOfTheColumns() throws SQLException {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache = new TableSchemaCache(url(), USER, PASSWORD)) {
            TableSchema schema = cache.get(DB, CHARSET_TABLE);
            assertNotNull(schema);
            assertEquals("gbk", column(schema, "txt").getCharset());
            assertEquals("latin1", column(schema, "lat").getCharset());
            assertEquals("utf8mb4", column(schema, "utf").getCharset());
            // a column without a charset (a number) has none
            assertEquals("", column(schema, "qty").getCharset());
        }
    }

    @Test
    @DisplayName("the charset of a collation id is read from the source")
    void theCharsetOfACollation() throws SQLException {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache = new TableSchemaCache(url(), USER, PASSWORD)) {
            // the ids are the ones of information_schema.collations
            assertEquals("gbk", cache.charsetOf(28));
            assertEquals("utf8mb4", cache.charsetOf(45));
            assertEquals("latin1", cache.charsetOf(8));
            assertEquals("binary", cache.charsetOf(63));
            assertNull(cache.charsetOf(9999));
        }
    }

    @Test
    @DisplayName("an unknown table returns null")
    void unknownTable() throws SQLException {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache = new TableSchemaCache(url(), USER, PASSWORD)) {
            assertNull(cache.get(DB, "t_not_exists"));
        }
    }

    @Test
    @DisplayName("invalidating the cache after a DDL gives access to the new column")
    void invalidateAfterDdl() throws SQLException {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache = new TableSchemaCache(url(), USER, PASSWORD)) {
            assertEquals(11, cache.get(DB, TABLE).size());

            try (Statement st = admin.createStatement()) {
                st.execute("USE " + DB);
                st.execute("ALTER TABLE " + TABLE + " ADD COLUMN extra VARCHAR(32) DEFAULT NULL");
            }
            try {
                // the old schema is still there while the cache is not invalidated
                assertEquals(11, cache.get(DB, TABLE).size());

                cache.invalidate(DB, TABLE);
                assertEquals(12, cache.get(DB, TABLE).size());
            } finally {
                try (Statement st = admin.createStatement()) {
                    st.execute("USE " + DB);
                    st.execute("ALTER TABLE " + TABLE + " DROP COLUMN extra");
                }
            }
        }
    }
}
