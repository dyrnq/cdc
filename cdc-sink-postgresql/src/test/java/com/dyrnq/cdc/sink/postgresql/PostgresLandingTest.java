package com.dyrnq.cdc.sink.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SkippedRecordHandler;

/**
 * Tests of the landing into a PostgreSQL.
 *
 * <p>They run against the PostgreSQL of the local machine; the database is skipped when it is not
 * available.
 */
class PostgresLandingTest {

    private static final String URL = "jdbc:postgresql://127.0.0.1:5432/postgres";

    private static final String USER = "postgres";

    private static final String PASSWORD = "postgres";

    private static final String SCHEMA = "cdc_pg_landing_test";

    private static final TableSchemaInfo ORDER = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
            List.of("id"));

    /**
     * A table whose column holds a big text: the driver of the {@code COPY} reads the data in
     * pieces, so a row that is bigger than the piece is rendered in pieces too.
     */
    private static final TableSchemaInfo DOCUMENT = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("body", ColumnSchema.TEXT, 0, 0, 0, 0, true, false, false)),
            List.of("id"));

    /**
     * A table with a flag: the DDL of the source creates a boolean column (a {@code TINYINT(1)}
     * becomes a {@code BOOLEAN}), the value of the source is a number.
     */
    private static final TableSchemaInfo FLAG = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("flag", ColumnSchema.TINYINT, 0, 0, 0, 0, true, false, false)),
            List.of("id"));

    /**
     * A table with a time: MySQL allows a time that is negative and a time that is longer than a
     * day, PostgreSQL holds a time of the day.
     */
    private static final TableSchemaInfo SHIFT = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("span", ColumnSchema.TIME, 0, 0, 0, 0, true, false, false)),
            List.of("id"));

    private static void assumeAvailable() {
        try (Connection c = DriverManager.getConnection(URL, USER, PASSWORD)) {
            assertTrue(c.isValid(2));
        } catch (SQLException e) {
            Assumptions.assumeTrue(false, "the local PostgreSQL is unavailable, skipping");
        }
    }

    @BeforeEach
    void removeTheSchema() {
        try (Connection c = DriverManager.getConnection(URL, USER, PASSWORD);
                Statement statement = c.createStatement()) {
            statement.execute("DROP SCHEMA IF EXISTS \"" + SCHEMA + "\" CASCADE");
        } catch (SQLException e) {
            // the schema does not exist: nothing to remove
        }
    }

    private static PostgresSinkWriter writer(String... options) throws Exception {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("url", URL);
        values.put("username", USER);
        values.put("password", PASSWORD);
        values.put("schema", SCHEMA);
        for (int i = 0; i < options.length; i += 2) {
            values.put(options[i], options[i + 1]);
        }
        SinkContext context = new SinkContext("postgresql", "test", List.of(), "", SpiOptions.of(values));
        return new PostgresSinkWriter(context);
    }

    private static PostgresSinkWriter writer(SkippedRecordHandler skipped, String... options) throws Exception {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("url", URL);
        values.put("username", USER);
        values.put("password", PASSWORD);
        values.put("schema", SCHEMA);
        for (int i = 0; i < options.length; i += 2) {
            values.put(options[i], options[i + 1]);
        }
        return new PostgresSinkWriter(PostgresSinkOptions.from(SpiOptions.of(values)), skipped);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("amount", "10.50");
        row.put("created_at", "2024-01-15T10:20:30.123Z");
        row.put("__cdc_f_ts", 1700000000000L);
        return row;
    }

    private static SinkRecord change(OpType op, String table, Map<String, Object> row, String key) {
        return new SinkRecord("flink.demo." + table, key, op, "demo", table, "", 1700000000000L, row, ORDER);
    }

    private static SinkRecord document(long id, String body) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("body", body);
        row.put("__cdc_f_ts", 1700000000000L);
        return new SinkRecord(
                "flink.demo.t_doc",
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                "t_doc",
                "",
                1700000000000L,
                row,
                DOCUMENT);
    }

    /**
     * A row with a flag: the value of the source is a number, the column of the destination is a
     * boolean.
     */
    private static SinkRecord flag(long id, int value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("flag", value);
        row.put("__cdc_f_ts", 1700000000000L);
        return new SinkRecord(
                "flink.demo.t_flag",
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                "t_flag",
                "",
                1700000000000L,
                row,
                FLAG);
    }

    /**
     * A row with a time.
     */
    private static SinkRecord shift(long id, String span) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("span", span);
        row.put("__cdc_f_ts", 1700000000000L);
        return new SinkRecord(
                "flink.demo.t_shift",
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                "t_shift",
                "",
                1700000000000L,
                row,
                SHIFT);
    }

    private static Object query(String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(URL, USER, PASSWORD);
                Statement statement = c.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            if (!rs.next()) {
                return null;
            }
            return rs.getObject(1);
        }
    }

    private static int count(String table) throws SQLException {
        return ((Number) query("SELECT COUNT(*) FROM \"" + SCHEMA + "\".\"" + table + "\"")).intValue();
    }

    @Test
    @DisplayName("the rows are written with COPY and the table is created out of the schema")
    void theRowsAreWrittenWithCopy() throws Exception {
        assumeAvailable();
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            batch.add(change(OpType.INSERT, "t_order", row(i, "name " + i), String.valueOf(i)));
        }
        try (PostgresSinkWriter writer = writer()) {
            writer.write(batch);
        }
        assertEquals(5, count("t_order"));
        assertEquals("name 3", query("SELECT name FROM \"" + SCHEMA + "\".\"t_order\" WHERE id = 3"));
        assertEquals("10.50", String.valueOf(query("SELECT amount FROM \"" + SCHEMA + "\".\"t_order\" WHERE id = 3")));
    }

    @Test
    @DisplayName("the fast path and the ordinary path give the same result")
    void theFastPathAndTheOrdinaryPath() throws Exception {
        assumeAvailable();
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            batch.add(change(OpType.INSERT, "t_order", row(i, "name " + i), String.valueOf(i)));
        }
        try (PostgresSinkWriter writer = writer("copy", "false")) {
            writer.write(batch);
        }
        assertEquals(5, count("t_order"));
        assertEquals("name 3", query("SELECT name FROM \"" + SCHEMA + "\".\"t_order\" WHERE id = 3"));
    }

    @Test
    @DisplayName("a boolean column of the destination takes the row")
    void aBooleanColumn() throws Exception {
        assumeAvailable();
        // The table of the destination is the one the DDL of the source creates: a TINYINT(1)
        // becomes a BOOLEAN, and the value of the source is a number.
        try (Connection c = DriverManager.getConnection(URL, USER, PASSWORD);
                Statement statement = c.createStatement()) {
            statement.execute("CREATE SCHEMA \"" + SCHEMA + "\"");
            statement.execute("CREATE TABLE \"" + SCHEMA + "\".\"t_flag\" (\"id\" BIGINT NOT NULL,"
                    + " \"flag\" BOOLEAN, PRIMARY KEY (\"id\"))");
        }
        // one row: the ordinary path
        try (PostgresSinkWriter writer = writer()) {
            writer.write(List.of(flag(1, 1)));
        }
        // three rows: the fast path
        try (PostgresSinkWriter writer = writer()) {
            writer.write(List.of(flag(2, 0), flag(3, 1), flag(4, 0)));
        }
        assertEquals(4, count("t_flag"));
        assertEquals(Boolean.TRUE, query("SELECT flag FROM \"" + SCHEMA + "\".\"t_flag\" WHERE id = 1"));
        assertEquals(Boolean.FALSE, query("SELECT flag FROM \"" + SCHEMA + "\".\"t_flag\" WHERE id = 2"));
        assertEquals(Boolean.TRUE, query("SELECT flag FROM \"" + SCHEMA + "\".\"t_flag\" WHERE id = 3"));
    }

    @Test
    @DisplayName("a time that is not a time of the day is a permanent failure")
    void aTimeThatIsNotATimeOfTheDay() throws Exception {
        assumeAvailable();
        // MySQL allows a time that is negative and a time that is longer than a day: the value
        // does not fit into the time of PostgreSQL, and it will never land. The failure is a
        // permanent one, so that the landing does not retry the batch for ever.
        try (PostgresSinkWriter writer = writer()) {
            writer.write(List.of(shift(1, "10:20:30")));
            // one row: the ordinary path
            NonRetryableException failure =
                    assertThrows(NonRetryableException.class, () -> writer.write(List.of(shift(2, "838:59:59"))));
            assertTrue(
                    failure.getMessage().contains("838:59:59"),
                    "the failure does not carry the value: " + failure.getMessage());
            // three rows: the fast path (the COPY is refused, the rows are written one by one)
            assertThrows(
                    NonRetryableException.class,
                    () -> writer.write(List.of(shift(3, "838:59:59"), shift(4, "10:20:30"), shift(5, "11:20:30"))));
        }
        // only the row that fits is in the destination
        assertEquals(1, count("t_shift"));
    }

    @Test
    @DisplayName("a batch of big rows is written with COPY")
    void aBatchOfBigRows() throws Exception {
        assumeAvailable();
        // A row of a few hundred kilobytes: the driver reads the data of a COPY in pieces, so
        // the row is rendered in pieces too. The characters that have a meaning in the text
        // format of the COPY (the tabulation, the new line, the backslash) are in the text, so
        // that the way back is checked as well.
        String body = "x".repeat(256 * 1024) + "\t\n\\end";
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            batch.add(document(i, body + "-" + i));
        }
        try (PostgresSinkWriter writer = writer()) {
            writer.write(batch);
            // the same batch again: the landing is idempotent
            writer.write(batch);
        }
        assertEquals(3, count("t_doc"));
        assertEquals(body + "-2", query("SELECT body FROM \"" + SCHEMA + "\".\"t_doc\" WHERE id = 2"));
    }

    @Test
    @DisplayName("the same batch written twice leaves one row")
    void theLandingIsIdempotent() throws Exception {
        assumeAvailable();
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            batch.add(change(OpType.INSERT, "t_order", row(i, "name " + i), String.valueOf(i)));
        }
        try (PostgresSinkWriter writer = writer()) {
            writer.write(batch);
            writer.write(batch);
        }
        assertEquals(5, count("t_order"));
    }

    @Test
    @DisplayName("an update overwrites the row")
    void anUpdateOverwritesTheRow() throws Exception {
        assumeAvailable();
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            batch.add(change(OpType.INSERT, "t_order", row(i, "name " + i), String.valueOf(i)));
        }
        try (PostgresSinkWriter writer = writer()) {
            writer.write(batch);
            writer.write(List.of(change(OpType.UPDATE_AFTER, "t_order", row(3L, "changed"), "3")));
        }
        assertEquals(5, count("t_order"));
        assertEquals("changed", query("SELECT name FROM \"" + SCHEMA + "\".\"t_order\" WHERE id = 3"));
    }

    @Test
    @DisplayName("a delete removes the row")
    void aDeleteRemovesTheRow() throws Exception {
        assumeAvailable();
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            batch.add(change(OpType.INSERT, "t_order", row(i, "name " + i), String.valueOf(i)));
        }
        try (PostgresSinkWriter writer = writer()) {
            writer.write(batch);
            writer.write(List.of(change(OpType.DELETE, "t_order", row(3L, "name 3"), "3")));
        }
        assertEquals(4, count("t_order"));
    }

    @Test
    @DisplayName("a table without a primary key lands in the technical key column")
    void theTechnicalKeyColumn() throws Exception {
        assumeAvailable();
        TableSchemaInfo source = new TableSchemaInfo(ORDER.columns(), List.of());
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            batch.add(new SinkRecord(
                    "flink.demo.t_event",
                    String.valueOf(i),
                    OpType.INSERT,
                    "demo",
                    "t_event",
                    "",
                    1700000000000L,
                    row(i, "name " + i),
                    source));
        }
        try (PostgresSinkWriter writer = writer()) {
            writer.write(batch);
        }
        assertEquals(3, count("t_event"));
        assertEquals("2", query("SELECT __cdc_key FROM \"" + SCHEMA + "\".\"t_event\" WHERE id = 2"));
    }

    @Test
    @DisplayName("a column of the source named f_ts keeps its value in the fast path")
    void aColumnOfTheSourceNamedFtsKeepsItsValue() throws Exception {
        assumeAvailable();
        // The fast path (COPY) has to write the same values as the ordinary path: the value of
        // the column of the source, not the wall clock of the capture.
        TableSchemaInfo source = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"));
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", i);
            row.put("f_ts", 1700000000123L);
            row.put("__cdc_f_ts", 1700000000999L);
            batch.add(new SinkRecord(
                    "flink.demo.t_fts",
                    String.valueOf(i),
                    OpType.INSERT,
                    "demo",
                    "t_fts",
                    "",
                    1700000000000L,
                    row,
                    source));
        }
        try (PostgresSinkWriter writer = writer()) {
            writer.write(batch);
        }
        assertEquals(3, count("t_fts"));
        Object value = query("SELECT f_ts FROM \"" + SCHEMA + "\".\"t_fts\" WHERE id = 2");
        assertEquals(
                1700000000123L,
                ((Number) value).longValue(),
                "the value of the column of the source was replaced by the timestamp of the capture");
    }

    @Test
    @DisplayName("the timestamp of the materialization is written in the fast path")
    void theTimestampIsWrittenInTheFastPath() throws Exception {
        assumeAvailable();
        List<SinkRecord> batch = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            batch.add(change(OpType.INSERT, "t_order", row(i, "name " + i), String.valueOf(i)));
        }
        try (PostgresSinkWriter writer = writer("include-f-ts", "true")) {
            writer.write(batch);
        }
        Object value = query("SELECT f_ts FROM \"" + SCHEMA + "\".\"t_order\" WHERE id = 2");
        assertEquals(
                1700000000000L, ((Number) value).longValue(), "the timestamp of the materialization was not written");
    }

    @Test
    @DisplayName("the DDL of MySQL is translated and applied")
    void theDdlIsTranslated() throws Exception {
        assumeAvailable();
        String ddl = "ALTER TABLE `demo`.`t_order` ADD COLUMN `note` VARCHAR(128) NOT NULL";
        try (PostgresSinkWriter writer = writer("apply-ddl", "true")) {
            writer.write(List.of(change(OpType.INSERT, "t_order", row(1L, "first"), "1")));
            writer.write(List.of(new SinkRecord(
                    "flink.demo.t_order", "", OpType.DDL, "demo", "t_order", ddl, 1700000000000L, Map.of())));
        }
        assertEquals("character varying", columnType("t_order", "note"));
        // the row that was written before the column existed gets the default of MySQL
        assertEquals("", query("SELECT note FROM \"" + SCHEMA + "\".\"t_order\" WHERE id = 1"));
    }

    @Test
    @DisplayName("a DDL that cannot be translated is a permanent failure")
    void aDdlThatCannotBeTranslated() throws Exception {
        assumeAvailable();
        // The syntax of MySQL is not the syntax of PostgreSQL: the statement is not applied as
        // it is (the destination would answer with a syntax error, and the sink could not tell
        // it from a transient failure). The failure is permanent, so the sink waits for an
        // operator, or it writes the change to the dead letter and goes on with the rest of the
        // batch.
        String ddl = "ALTER DATABASE `demo` DEFAULT CHARACTER SET utf8mb4";
        try (PostgresSinkWriter writer = writer("apply-ddl", "true")) {
            writer.write(List.of(change(OpType.INSERT, "t_order", row(1L, "first"), "1")));
            NonRetryableException failure = assertThrows(
                    NonRetryableException.class,
                    () -> writer.write(List.of(new SinkRecord(
                            "flink.demo.t_order", "", OpType.DDL, "demo", "t_order", ddl, 1700000000000L, Map.of()))));
            assertTrue(
                    failure.getMessage().contains("cannot be translated"),
                    "the failure does not say what is wrong: " + failure.getMessage());
            assertEquals("demo", failure.record().database(), "the failure carries the wrong change");
        }
        // the row that was written before the DDL is still there
        assertEquals(1, count("t_order"));
    }

    @Test
    @DisplayName("a DDL that cannot be translated is skipped when the policy says so")
    void aDdlThatCannotBeTranslatedIsSkipped() throws Exception {
        assumeAvailable();
        // The policy of the DDL is 'skip': the statement is dropped, and it is written to the
        // dead letter, so that it is not lost.
        List<SinkRecord> reported = new ArrayList<>();
        String ddl = "ALTER DATABASE `demo` DEFAULT CHARACTER SET utf8mb4";
        try (PostgresSinkWriter writer =
                writer((record, reason) -> reported.add(record), "apply-ddl", "true", "ddl-policy", "skip")) {
            writer.write(List.of(change(OpType.INSERT, "t_order", row(1L, "first"), "1")));
            writer.write(List.of(new SinkRecord(
                    "flink.demo.t_order", "", OpType.DDL, "demo", "t_order", ddl, 1700000000000L, Map.of())));
        }
        assertEquals(1, count("t_order"));
        assertEquals(1, reported.size(), "the skipped DDL was not reported: " + reported.size());
        assertEquals(OpType.DDL, reported.get(0).op(), "the wrong change was reported");
    }

    @Test
    @DisplayName("a DDL that carries no statement is not a failure")
    void aDdlThatCarriesNoStatement() throws Exception {
        assumeAvailable();
        // A DDL change that carries no statement has nothing to apply: it is not a failure, and
        // it does not block the partition.
        try (PostgresSinkWriter writer = writer("apply-ddl", "true")) {
            writer.write(List.of(new SinkRecord(
                    "flink.demo.t_order", "", OpType.DDL, "demo", "t_order", "", 1700000000000L, Map.of())));
        }
    }

    /**
     * The type of a column of the destination.
     *
     * @param table  the name of the table
     * @param column the name of the column
     * @return the type, as PostgreSQL names it
     * @throws SQLException when the column cannot be read
     */
    private static String columnType(String table, String column) throws SQLException {
        Object type = query("SELECT data_type FROM information_schema.columns WHERE table_schema = '" + SCHEMA
                + "' AND table_name = '" + table + "' AND column_name = '" + column + "'");
        return type == null ? null : String.valueOf(type);
    }
}
