package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SkippedRecordHandler;

/**
 * Tests of the landing into a JDBC database.
 *
 * <p>They run against the MySQL and the PostgreSQL of the local machine; the databases that are
 * not available are skipped.
 */
class JdbcSinkLandingTest {

    private static final String SCHEMA = "cdc_landing_test";

    /**
     * A name that is longer than the VARCHAR(64) of the destination.
     */
    private static final String LONG_NAME = "a name that is much much much longer than the column of the destination";

    private static final TableSchemaInfo ORDER = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
            List.of("id"));

    /**
     * The schema of a table whose primary key is made of two columns.
     */
    private static final TableSchemaInfo COMPOSITE = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
            List.of("id", "name"));

    /**
     * The schema of a table whose primary key is made of two columns of text.
     */
    private static final TableSchemaInfo PAIR = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("a", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, true, false),
                    new ColumnSchema("b", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, true, false)),
            List.of("a", "b"));

    /**
     * The schema of a table whose counter is an unsigned INT.
     */
    private static final TableSchemaInfo UNSIGNED = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("counter", ColumnSchema.INT, 0, 0, 0, 0, true, false, true)),
            List.of("id"));

    /**
     * The schema of a table whose column is named f_ts.
     */
    private static final TableSchemaInfo FTS = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
            List.of("id"));

    /**
     * The schema of a table whose column cannot be null.
     */
    private static final TableSchemaInfo ORDER_WITH_STATUS = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false),
                    new ColumnSchema("status", ColumnSchema.INT, 0, 0, 0, 0, false, false, false)),
            List.of("id"));

    /**
     * The schema of a table whose primary key is not known yet: the rows are written with the
     * technical key column.
     */
    private static final TableSchemaInfo ORDER_WITHOUT_KEY = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
            List.of());

    /**
     * The schema of a table of a parent.
     */
    private static final TableSchemaInfo PARENT = new TableSchemaInfo(
            List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of("id"));

    /**
     * The schema of a table of a child: it refers to a row of a parent.
     */
    private static final TableSchemaInfo CHILD = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("parent_id", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
            List.of("id"));

    static Stream<TestDatabases.Database> databases() {
        return TestDatabases.all().stream();
    }

    @BeforeEach
    void removeTheSchema() {
        for (TestDatabases.Database database : TestDatabases.all()) {
            TestDatabases.drop(database, SCHEMA);
        }
    }

    private static void assumeAvailable(TestDatabases.Database database) {
        try (Connection c = TestDatabases.connect(database)) {
            assertNotNull(c);
        } catch (SQLException e) {
            Assumptions.assumeTrue(false, "the local " + database.name() + " is unavailable, skipping");
        }
    }

    private static JdbcSinkWriter writer(TestDatabases.Database database, String... options) throws Exception {
        return writer(database, null, options);
    }

    private static JdbcSinkWriter writer(
            TestDatabases.Database database, SkippedRecordHandler skipped, String... options) throws Exception {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("url", database.url());
        values.put("username", database.username());
        values.put("password", database.password());
        values.put("schema", SCHEMA);
        for (int i = 0; i < options.length; i += 2) {
            values.put(options[i], options[i + 1]);
        }
        SinkContext context = new SinkContext("jdbc", "test", List.of(), "", SpiOptions.of(values), skipped);
        return new JdbcSinkWriter(context);
    }

    private static Map<String, Object> row(Object id, String name, String amount, String createdAt) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("amount", amount);
        row.put("created_at", createdAt);
        row.put("__cdc_f_ts", 1700000000000L);
        return row;
    }

    private static SinkRecord change(
            OpType op, String table, Map<String, Object> row, TableSchemaInfo schema, String key) {
        return change(op, table, row, schema, key, null, null);
    }

    private static SinkRecord change(
            OpType op,
            String table,
            Map<String, Object> row,
            TableSchemaInfo schema,
            String key,
            Map<String, Object> before,
            String beforeKey) {
        return new SinkRecord(
                "flink.demo." + table, key, op, "demo", table, "", 1700000000000L, row, schema, before, beforeKey);
    }

    /**
     * The image of a row before a change.
     *
     * <p>It carries no {@code __cdc_f_ts}: it is the state of the row before the change, not a row
     * of its own.
     *
     * @param id        the identifier of the row
     * @param name      the name of the row
     * @param amount    the amount of the row
     * @param createdAt the moment the row was created
     * @return the image
     */
    private static Map<String, Object> before(Object id, String name, String amount, String createdAt) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("amount", amount);
        row.put("created_at", createdAt);
        return row;
    }

    private static Object query(TestDatabases.Database database, String sql) throws SQLException {
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            if (!rs.next()) {
                return null;
            }
            Object value = rs.getObject(1);
            return value;
        }
    }

    private static String table(TestDatabases.Database database, String table) {
        return "mysql".equals(database.name())
                ? "`" + SCHEMA + "`.`" + table + "`"
                : "\"" + SCHEMA + "\".\"" + table + "\"";
    }

    /**
     * Creates the tables of a parent and of a child, with a foreign key between them.
     *
     * <p>The landing does not create the foreign keys: they are the ones of the destination, and
     * they are what makes the order of the changes of a transaction matter.
     *
     * @param database the database of the test
     * @throws SQLException when the tables cannot be created
     */
    private static void createParentAndChild(TestDatabases.Database database) throws SQLException {
        String parent = table(database, "t_parent");
        String child = table(database, "t_child");
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement()) {
            if ("mysql".equals(database.name())) {
                statement.execute("CREATE DATABASE IF NOT EXISTS `" + SCHEMA + "`");
            } else {
                statement.execute("CREATE SCHEMA IF NOT EXISTS \"" + SCHEMA + "\"");
            }
            statement.execute("CREATE TABLE " + parent + " (id BIGINT NOT NULL PRIMARY KEY)");
            statement.execute("CREATE TABLE " + child + " (id BIGINT NOT NULL PRIMARY KEY, parent_id BIGINT, "
                    + "CONSTRAINT fk_t_child_parent FOREIGN KEY (parent_id) REFERENCES " + parent + " (id))");
        }
    }

    /**
     * The row of a parent.
     *
     * @param id the identifier of the row
     * @return the row
     */
    private static Map<String, Object> parentRow(long id) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        return row;
    }

    /**
     * The row of a child.
     *
     * @param id       the identifier of the row
     * @param parentId the identifier of the parent of the row
     * @return the row
     */
    private static Map<String, Object> childRow(long id, long parentId) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("parent_id", parentId);
        return row;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the table is created out of the schema and the row is written")
    void theTableIsCreated(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
        }
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"));
        assertEquals("first", query(database, "SELECT name FROM " + table(database, "t_order")));
        assertEquals("10.50", String.valueOf(query(database, "SELECT amount FROM " + table(database, "t_order"))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a transaction that touches several tables is written in the order of the binlog")
    void aTransactionThatTouchesSeveralTables(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The transaction of the source deletes a child, inserts the parent that the new child
        // refers to, and inserts the child. The parent has to be written before the child that
        // refers to it: the destination refuses a child whose parent is not there.
        createParentAndChild(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(
                    change(OpType.INSERT, "t_parent", parentRow(1L), PARENT, "1"),
                    change(OpType.INSERT, "t_child", childRow(1L, 1L), CHILD, "1")));
        }
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(
                    change(OpType.DELETE, "t_child", childRow(1L, 1L), CHILD, "1"),
                    change(OpType.INSERT, "t_parent", parentRow(2L), PARENT, "2"),
                    change(OpType.INSERT, "t_child", childRow(2L, 2L), CHILD, "2")));
        }
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_child"));
        assertEquals(2, TestDatabases.count(database, SCHEMA, "t_parent"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an unsigned int keeps every digit when it lands")
    void anUnsignedIntKeepsEveryDigit(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // An unsigned INT holds 4294967295: the value does not fit into a signed 32 bit
        // integer, and it has to reach the destination as it is.
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("counter", 4294967295L);
        row.put("__cdc_f_ts", 1700000000000L);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(OpType.INSERT, "t_unsigned", row, UNSIGNED, "1")));
        }
        Object value = query(database, "SELECT counter FROM " + table(database, "t_unsigned"));
        assertNotNull(value, "the row is not in the destination");
        assertEquals(4294967295L, ((Number) value).longValue(), "the value of the unsigned int changed on the way");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a column of the source named f_ts keeps its value when it lands")
    void aColumnNamedFtsKeepsItsValue(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The timestamp of the materialization travels under its technical name, so it never
        // takes the place of a column of the source: the column named f_ts holds the value of
        // the source, not the wall clock of the capture.
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("f_ts", 1700000000123L);
        row.put("__cdc_f_ts", 1700000000999L);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(OpType.INSERT, "t_fts", row, FTS, "1")));
        }
        Object value = query(database, "SELECT f_ts FROM " + table(database, "t_fts"));
        assertNotNull(value, "the row is not in the destination");
        assertEquals(
                1700000000123L,
                ((Number) value).longValue(),
                "the value of the column of the source was replaced by the timestamp of the capture");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a column that cannot be null is added to a table that has rows")
    void aColumnThatCannotBeNullIsAdded(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The source adds a column that cannot be null. PostgreSQL refuses to add such a column
        // to a table that already has rows, while MySQL fills the rows with the implicit default
        // of the type. The column is added the way the schema evolution says it is added:
        // nullable and without a default.
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
        }
        Map<String, Object> row = row(2L, "second", "10.50", "2024-01-15T10:20:30.123Z");
        row.put("status", 1);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(OpType.INSERT, "t_order", row, ORDER_WITH_STATUS, "2")));
        }
        assertEquals(2, TestDatabases.count(database, SCHEMA, "t_order"));
        assertEquals(1, query(database, "SELECT status FROM " + table(database, "t_order") + " WHERE id = 2"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a schema of the destination that cannot be evolved is a permanent failure")
    void aSchemaThatCannotBeEvolved(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The source's table gains a primary key, and the rows of the destination have the same
        // identifier: the constraint cannot be added, and it will not be added on the next
        // attempt either. The failure is permanent, so the policy of the landing decides what
        // happens to the change (it waits for an operator, or it goes to the dead letter).
        try (JdbcSinkWriter writer = writer(database)) {
            // two rows with the same identifier: the source has no primary key yet
            writer.write(List.of(
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                            ORDER_WITHOUT_KEY,
                            "a"),
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(1L, "second", "10.50", "2024-01-15T10:20:30.123Z"),
                            ORDER_WITHOUT_KEY,
                            "b")));
        }
        try (JdbcSinkWriter writer = writer(database)) {
            // the source's table has a primary key now: it cannot be added to the rows that are
            // already there
            NonRetryableException failure = assertThrows(
                    NonRetryableException.class,
                    () -> writer.write(List.of(change(
                            OpType.INSERT,
                            "t_order",
                            row(2L, "third", "10.50", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "2"))));
            assertTrue(
                    failure.getMessage().contains("evolved"),
                    "the failure does not say what is wrong: " + failure.getMessage());
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the same batch written twice leaves one row")
    void theLandingIsIdempotent(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        List<SinkRecord> batch = List.of(
                change(OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1"));
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(batch);
            writer.write(batch);
        }
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an update overwrites the row")
    void anUpdateOverwritesTheRow(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            writer.write(List.of(change(
                    OpType.UPDATE_AFTER,
                    "t_order",
                    row(1L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                    ORDER,
                    "1")));
        }
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"));
        assertEquals("second", query(database, "SELECT name FROM " + table(database, "t_order")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a delete removes the row")
    void aDeleteRemovesTheRow(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            writer.write(List.of(change(
                    OpType.DELETE, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
        }
        assertEquals(0, TestDatabases.count(database, SCHEMA, "t_order"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an update that changes the primary key removes the row it replaces")
    void anUpdateThatChangesThePrimaryKey(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            writer.write(List.of(change(
                    OpType.UPDATE_AFTER,
                    "t_order",
                    row(2L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                    ORDER,
                    "2",
                    before(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                    "1")));
        }
        assertEquals(
                1,
                TestDatabases.count(database, SCHEMA, "t_order"),
                "the row of the old primary key is still in the destination");
        assertEquals(2L, ((Number) query(database, "SELECT id FROM " + table(database, "t_order"))).longValue());
        assertEquals("second", query(database, "SELECT name FROM " + table(database, "t_order")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an update that changes the composite primary key removes the row it replaces")
    void anUpdateThatChangesTheCompositePrimaryKey(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT,
                    "t_order",
                    row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                    COMPOSITE,
                    "1|first")));
            writer.write(List.of(change(
                    OpType.UPDATE_AFTER,
                    "t_order",
                    row(1L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                    COMPOSITE,
                    "1|second",
                    before(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                    "1|first")));
        }
        assertEquals(
                1,
                TestDatabases.count(database, SCHEMA, "t_order"),
                "the row of the old primary key is still in the destination");
        assertEquals("second", query(database, "SELECT name FROM " + table(database, "t_order")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an update of a table without a primary key removes the row of the old identity")
    void anUpdateWithoutAPrimaryKey(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        TableSchemaInfo source = new TableSchemaInfo(ORDER.columns(), List.of());
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT,
                    "t_event",
                    row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                    source,
                    "1|first")));
            writer.write(List.of(change(
                    OpType.UPDATE_AFTER,
                    "t_event",
                    row(2L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                    source,
                    "2|second",
                    before(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                    "1|first")));
        }
        assertEquals(
                1,
                TestDatabases.count(database, SCHEMA, "t_event"),
                "the row of the old identity is still in the destination");
        assertEquals(
                "2|second",
                query(database, "SELECT " + JdbcSinkOptions.KEY_COLUMN + " FROM " + table(database, "t_event")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the update that changes the primary key is idempotent")
    void theUpdateThatChangesThePrimaryKeyIsIdempotent(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        List<SinkRecord> batch = List.of(change(
                OpType.UPDATE_AFTER,
                "t_order",
                row(2L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                ORDER,
                "2",
                before(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                "1"));
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            // the batch is delivered twice (the at-least-once semantics of the sink)
            writer.write(batch);
            writer.write(batch);
        }
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"), "the row was written twice");
        assertEquals("second", query(database, "SELECT name FROM " + table(database, "t_order")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an update whose row before it is not known does not remove the row of the old identity")
    void anUpdateWithoutTheImageBeforeIt(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            // the capture did not publish the image before the change: the row the update replaces
            // cannot be identified, so the change is appended
            writer.write(List.of(change(
                    OpType.UPDATE_AFTER,
                    "t_order",
                    row(2L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                    ORDER,
                    "2")));
        }
        assertEquals(
                2,
                TestDatabases.count(database, SCHEMA, "t_order"),
                "the row of the old identity has to stay, the sink cannot know which one it is");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a table without a primary key lands in the technical key column")
    void theTechnicalKeyColumn(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        TableSchemaInfo source = new TableSchemaInfo(ORDER.columns(), List.of());
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_event", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), source, "1")));
            writer.write(List.of(change(
                    OpType.INSERT, "t_event", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), source, "1")));
        }
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_event"));
        assertEquals(
                "1", query(database, "SELECT " + JdbcSinkOptions.KEY_COLUMN + " FROM " + table(database, "t_event")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a change without a key is not landed in a table without a primary key")
    void aChangeWithoutAKeyIsNotLanded(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The table of the source has no primary key: the identity of the row is the key of the
        // message. The capture builds no key (key-strategy=NONE), so the change has no identity
        // at all: it cannot be written (the technical key column would be NULL, and a NULL never
        // matches a unique constraint) and it cannot be folded with the other changes either
        // (they would all look like the same row).
        TableSchemaInfo source = new TableSchemaInfo(ORDER.columns(), List.of());
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_event", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), source, "1")));
            Exception failure = assertThrows(
                    Exception.class,
                    () -> writer.write(List.of(
                            change(
                                    OpType.INSERT,
                                    "t_event",
                                    row(2L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                                    source,
                                    null),
                            change(
                                    OpType.INSERT,
                                    "t_event",
                                    row(3L, "third", "30.00", "2024-01-15T10:20:30.123Z"),
                                    source,
                                    null))));
            assertTrue(
                    failure instanceof NonRetryableException,
                    "the failure is not a permanent one: " + failure.getClass().getName() + ": "
                            + failure.getMessage());
            assertTrue(
                    failure.getMessage().contains("has no key"),
                    "the failure does not say that the change has no key: " + failure.getMessage());
            SinkRecord broken = ((NonRetryableException) failure).record();
            assertNotNull(broken, "the failure does not carry the change that cannot be landed");
            assertEquals("second", broken.row().get("name"), "the failure carries the wrong change");
        }
        // The batch that cannot be landed is not written: the row of the first change is the only
        // one there.
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_event"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a delete without a key is refused, it does not remove a row silently")
    void aDeleteWithoutAKeyIsRefused(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The delete of a row that cannot be identified removes nothing: the row of the
        // destination is not the one that the source deleted, and the change is not even a
        // failure. It has to be refused.
        TableSchemaInfo source = new TableSchemaInfo(ORDER.columns(), List.of());
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_event", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), source, "1")));
            Exception failure = assertThrows(
                    Exception.class,
                    () -> writer.write(List.of(change(
                            OpType.DELETE,
                            "t_event",
                            row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                            source,
                            null))));
            assertTrue(
                    failure instanceof NonRetryableException,
                    "the failure is not a permanent one: " + failure.getClass().getName() + ": "
                            + failure.getMessage());
            assertTrue(
                    failure.getMessage().contains("has no key"),
                    "the failure does not say that the change has no key: " + failure.getMessage());
        }
        // The row of the destination is still there: the delete did not remove a row that it
        // cannot identify.
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_event"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the changes that cannot be identified are not folded into one row")
    void theChangesThatCannotBeIdentifiedAreNotFolded(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The table of the destination is not the one the landing creates: its technical key
        // column accepts NULL (the table of a destination that was not created by the landing,
        // the one of an older version of the tool). The changes of a batch that cannot be
        // identified all have the same fold key, so only the last one of them would be written
        // and the others would be lost without a trace.
        createTableWithANullableKey(database, "t_event");
        TableSchemaInfo source = new TableSchemaInfo(ORDER.columns(), List.of());
        try (JdbcSinkWriter writer = writer(database)) {
            Exception failure = assertThrows(
                    Exception.class,
                    () -> writer.write(List.of(
                            change(
                                    OpType.INSERT,
                                    "t_event",
                                    row(2L, "second", "20.00", "2024-01-15T10:20:30.123Z"),
                                    source,
                                    null),
                            change(
                                    OpType.INSERT,
                                    "t_event",
                                    row(3L, "third", "30.00", "2024-01-15T10:20:30.123Z"),
                                    source,
                                    null))));
            assertTrue(
                    failure instanceof NonRetryableException,
                    "the failure is not a permanent one: " + failure.getClass().getName() + ": "
                            + failure.getMessage());
        }
        // Neither of the two changes is written: before the fix, one of them was written and the
        // other one was lost.
        assertEquals(0, TestDatabases.count(database, SCHEMA, "t_event"));
    }

    /**
     * Creates the table of the destination with a technical key column that accepts NULL.
     *
     * @param database the database
     * @param table    the name of the table
     * @throws SQLException when the table cannot be created
     */
    private static void createTableWithANullableKey(TestDatabases.Database database, String table) throws SQLException {
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement()) {
            JdbcDialect dialect = JdbcDialects.detect(c, database.url());
            statement.execute(dialect.createSchemaSql(SCHEMA));
            statement.execute(
                    "mysql".equals(database.name())
                            ? "CREATE TABLE IF NOT EXISTS `" + SCHEMA + "`.`" + table
                                    + "` (`id` BIGINT NOT NULL, `name`"
                                    + " VARCHAR(64), `amount` DECIMAL(10,2), `created_at` DATETIME(3), `__cdc_key` VARCHAR(512))"
                            : "CREATE TABLE IF NOT EXISTS \"" + SCHEMA + "\".\"" + table
                                    + "\" (\"id\" BIGINT NOT NULL, \"name\""
                                    + " VARCHAR(64), \"amount\" NUMERIC(10,2), \"created_at\" TIMESTAMP(3), \"__cdc_key\""
                                    + " VARCHAR(512))");
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a column that is missing in the destination is added")
    void aColumnIsAdded(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
        }
        // the source has got a new column
        TableSchemaInfo extended = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                        new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                        new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false),
                        new ColumnSchema("note", ColumnSchema.VARCHAR, 128, 0, 0, 0, true, false, false)),
                List.of("id"));
        try (JdbcSinkWriter writer = writer(database)) {
            Map<String, Object> row = row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z");
            row.put("note", "a note");
            writer.write(List.of(change(OpType.UPDATE_AFTER, "t_order", row, extended, "1")));
        }
        assertEquals("a note", query(database, "SELECT note FROM " + table(database, "t_order")));
    }

    /**
     * A row whose primary key is made of two columns of text.
     *
     * @param a the value of the first column of the key
     * @param b the value of the second column of the key
     * @return the row
     */
    private static Map<String, Object> pair(String a, String b) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("a", a);
        row.put("b", b);
        row.put("__cdc_f_ts", 1700000000000L);
        return row;
    }

    /**
     * @return the MySQL of the local machine
     */
    private static TestDatabases.Database mysql() {
        for (TestDatabases.Database database : TestDatabases.all()) {
            if ("mysql".equals(database.name())) {
                return database;
            }
        }
        throw new IllegalStateException("the MySQL of the tests is not there");
    }

    @Test
    @DisplayName("two rows whose key holds a NUL are two rows in the destination")
    void twoRowsWhoseKeyHoldsANul() throws Exception {
        TestDatabases.Database database = mysql();
        assumeAvailable(database);
        // The values of the key were joined with a NUL: the row ("x\0y", "z") and the row
        // ("x", "y\0z") had the same key, so they were folded: only the last one of them was
        // written and the other one was lost without a trace.
        // Only the MySQL of the test: PostgreSQL does not accept a NUL in a text.
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(
                    change(OpType.INSERT, "t_pair", pair("x\0y", "z"), PAIR, "1"),
                    change(OpType.INSERT, "t_pair", pair("x", "y\0z"), PAIR, "2")));
        }
        assertEquals(
                2,
                TestDatabases.count(database, SCHEMA, "t_pair"),
                "the two rows share one row of the destination: one of them was lost");
        assertEquals(
                "x\0y",
                query(database, "SELECT a FROM " + table(database, "t_pair") + " WHERE b = 'z'"),
                "the row of the first change is not in the destination");
        assertEquals(
                "y\0z",
                query(database, "SELECT b FROM " + table(database, "t_pair") + " WHERE a = 'x'"),
                "the row of the second change is not in the destination");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the DDL of the source is applied when the option is on")
    void theDdlIsApplied(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        String ddl = "mysql".equals(database.name())
                ? "ALTER TABLE `t_order` ADD COLUMN `note` VARCHAR(128)"
                : "ALTER TABLE \"t_order\" ADD COLUMN \"note\" VARCHAR(128)";
        try (JdbcSinkWriter writer = writer(database, "apply-ddl", "true")) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            writer.write(List.of(new SinkRecord(
                    "flink.demo.t_order", "", OpType.DDL, "demo", "t_order", ddl, 1700000000000L, Map.of())));
        }
        // the type is spelled differently by the two databases (varchar / character varying)
        assertTrue(columnType(database, "t_order", "note").contains("char"), "the column is added by the DDL");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the DDL is applied when the schema of the destination does not exist yet")
    void theDdlIsAppliedWhenTheSchemaIsMissing(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The schema of the destination (the database in MySQL, the schema in PostgreSQL) does
        // not exist: the test removes it before it starts. The DDL of the source names it, and
        // the database refuses the statement when the schema is not there.
        SinkRecord ddl = ddl("CREATE TABLE t_ddl (id bigint NOT NULL, PRIMARY KEY (id))", "t_ddl");
        try (JdbcSinkWriter writer = writer(database, "apply-ddl", "true")) {
            writer.write(List.of(ddl));
        }
        // the schema was created, and the table with it
        assertEquals(0, TestDatabases.count(database, SCHEMA, "t_ddl"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a row that does not fit fails the batch")
    void aRowThatDoesNotFit(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            assertThrows(
                    Exception.class,
                    () -> writer.write(List.of(change(
                            OpType.INSERT,
                            "t_order",
                            row(2L, LONG_NAME, "10.50", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "2"))));
        }
        // the failed batch is rolled back: only the first row is there
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a row that does not fit is skipped when the policy is skip")
    void aRowThatDoesNotFitIsSkipped(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database, "error-policy", "skip")) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            writer.write(List.of(
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(2L, LONG_NAME, "10.50", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "2"),
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(3L, "third", "30.00", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "3")));
        }
        // the row that did not fit is skipped, the other one is written
        assertEquals(2, TestDatabases.count(database, SCHEMA, "t_order"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a row that does not fit is a permanent failure, the sink is told which one it is")
    void aRowThatDoesNotFitIsPermanent(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            Exception failure = assertThrows(
                    Exception.class,
                    () -> writer.write(List.of(
                            change(
                                    OpType.INSERT,
                                    "t_order",
                                    row(2L, LONG_NAME, "10.50", "2024-01-15T10:20:30.123Z"),
                                    ORDER,
                                    "2"),
                            change(
                                    OpType.INSERT,
                                    "t_order",
                                    row(3L, "third", "30.00", "2024-01-15T10:20:30.123Z"),
                                    ORDER,
                                    "3"))));
            assertTrue(
                    failure instanceof NonRetryableException,
                    "the failure is not a permanent one: " + failure.getClass().getName() + ": "
                            + failure.getMessage());
            SinkRecord broken = ((NonRetryableException) failure).record();
            assertNotNull(broken, "the failure does not carry the change that cannot be landed");
            assertEquals("2", broken.key(), "the failure carries the wrong change: " + broken.summary());
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a change whose conflict target is not in the destination is a permanent failure")
    void aConflictTargetThatIsNotInTheDestination(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The conflict target of the source is the column 'id', but the table of the destination
        // does not have it (the evolution of the schema is off): the upsert can never be
        // written. The failure is permanent, so the sink waits for an operator, or it writes
        // the change to the dead letter and goes on with the rest of the batch.
        createTable(database, "t_order", "name VARCHAR(64) NOT NULL, PRIMARY KEY (name)");
        try (JdbcSinkWriter writer = writer(database, "schema-evolution", "none", "apply-ddl", "true")) {
            Exception failure = assertThrows(
                    Exception.class,
                    () -> writer.write(List.of(change(
                            OpType.INSERT,
                            "t_order",
                            row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "1"))));
            assertTrue(
                    failure instanceof NonRetryableException,
                    "the failure is not a permanent one: " + failure.getClass().getName() + ": "
                            + failure.getMessage());
            SinkRecord broken = ((NonRetryableException) failure).record();
            assertNotNull(broken, "the failure does not carry the change that cannot be landed");
            assertEquals("1", broken.key(), "the failure carries the wrong change: " + broken.summary());
            assertTrue(
                    failure.getMessage().contains("id"),
                    "the failure does not say which column is missing: " + failure.getMessage());
        }
    }

    /**
     * Creates a table of the destination, the way the test needs it.
     *
     * @param database the database
     * @param table    the name of the table
     * @param columns  the columns of the table
     */
    private static void createTable(TestDatabases.Database database, String table, String columns) {
        boolean mysql = "mysql".equals(database.name());
        String schema = mysql ? "`" + SCHEMA + "`" : "\"" + SCHEMA + "\"";
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement()) {
            statement.execute(
                    mysql ? "CREATE DATABASE IF NOT EXISTS " + schema : "CREATE SCHEMA IF NOT EXISTS " + schema);
            statement.execute("CREATE TABLE " + schema + "." + (mysql ? "`" + table + "`" : "\"" + table + "\"") + " ("
                    + columns + ")");
        } catch (SQLException e) {
            throw new IllegalStateException("the table of the test cannot be created", e);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a value that cannot be converted is a permanent failure, the sink is told which one it is")
    void aValueThatCannotBeConverted(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        // The column of the source is a DECIMAL and the value is a text: the conversion fails,
        // and it fails in the same way on every attempt. The change will never land, so the
        // failure is permanent: the sink waits for an operator, or it writes the change to the
        // dead letter and goes on with the rest of the batch.
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(
                    OpType.INSERT, "t_order", row(1L, "first", "10.50", "2024-01-15T10:20:30.123Z"), ORDER, "1")));
            Exception failure = assertThrows(
                    Exception.class,
                    () -> writer.write(List.of(
                            change(
                                    OpType.INSERT,
                                    "t_order",
                                    row(2L, "second", "not a number", "2024-01-15T10:20:30.123Z"),
                                    ORDER,
                                    "2"),
                            change(
                                    OpType.INSERT,
                                    "t_order",
                                    row(3L, "third", "30.00", "2024-01-15T10:20:30.123Z"),
                                    ORDER,
                                    "3"))));
            assertTrue(
                    failure instanceof NonRetryableException,
                    "the failure is not a permanent one: " + failure.getClass().getName() + ": "
                            + failure.getMessage());
            SinkRecord broken = ((NonRetryableException) failure).record();
            assertNotNull(broken, "the failure does not carry the change that cannot be landed");
            assertEquals("2", broken.key(), "the failure carries the wrong change: " + broken.summary());
            assertTrue(
                    failure.getMessage().contains("amount"),
                    "the failure does not say which column it is: " + failure.getMessage());
            assertTrue(
                    failure.getMessage().contains("not a number"),
                    "the failure does not carry the value: " + failure.getMessage());
        }
        // the failed batch is rolled back: only the first row is there
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a value that cannot be converted is skipped when the policy is skip")
    void aValueThatCannotBeConvertedIsSkipped(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        List<SinkRecord> reported = new ArrayList<>();
        try (JdbcSinkWriter writer =
                writer(database, (record, reason) -> reported.add(record), "error-policy", "skip")) {
            writer.write(List.of(
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(2L, "second", "not a number", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "2"),
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(3L, "third", "30.00", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "3")));
        }
        // the row whose value does not fit is skipped, the other one is written
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"));
        assertEquals(1, reported.size(), "the skipped row was not reported: " + reported.size());
        assertEquals(
                "2",
                reported.get(0).key(),
                "the wrong row was reported: " + reported.get(0).summary());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the row that is skipped is reported to the sink, so that it is not lost")
    void theSkippedRowIsReported(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        List<SinkRecord> reported = new ArrayList<>();
        try (JdbcSinkWriter writer =
                writer(database, (record, reason) -> reported.add(record), "error-policy", "skip")) {
            writer.write(List.of(
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(2L, LONG_NAME, "10.50", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "2"),
                    change(
                            OpType.INSERT,
                            "t_order",
                            row(3L, "third", "30.00", "2024-01-15T10:20:30.123Z"),
                            ORDER,
                            "3")));
        }
        assertEquals(1, reported.size(), "the skipped row was not reported: " + reported.size());
        assertEquals(
                "2",
                reported.get(0).key(),
                "the wrong row was reported: " + reported.get(0).summary());
        // the row that fits is written
        assertEquals(1, TestDatabases.count(database, SCHEMA, "t_order"));
    }

    /**
     * The type of a column of the destination.
     *
     * @param database the database
     * @param table    the name of the table
     * @param column   the name of the column
     * @return the type, in lower case
     * @throws SQLException when the metadata cannot be read
     */
    private static String columnType(TestDatabases.Database database, String table, String column) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        try (Connection c = TestDatabases.connect(database);
                ResultSet rs =
                        c.getMetaData().getColumns(mysql ? SCHEMA : null, mysql ? null : SCHEMA, table, column)) {
            assertTrue(rs.next(), "the column " + column + " does not exist in " + table);
            return rs.getString("TYPE_NAME").toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Creates the schema (or the database) of the tests.
     *
     * <p>The DDL of the source is applied to the schema of the destination, and the schema does
     * not exist when the DDL is the first thing that is written.
     *
     * @param database the database
     * @throws SQLException when the schema cannot be created
     */
    private static void createSchema(TestDatabases.Database database) throws SQLException {
        String sql = "mysql".equals(database.name())
                ? "CREATE DATABASE IF NOT EXISTS `" + SCHEMA + "`"
                : "CREATE SCHEMA IF NOT EXISTS \"" + SCHEMA + "\"";
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * A DDL of the source.
     *
     * @param statement the statement
     * @param table     the table it names
     * @return the change
     */
    private static SinkRecord ddl(String statement, String table) {
        return new SinkRecord(
                "flink.demo." + table, null, OpType.DDL, "demo", table, statement, 1700000000000L, Map.of());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a DDL that is applied again is not a failure")
    void aDdlThatIsAppliedAgain(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createSchema(database);
        SinkRecord ddl = ddl("CREATE TABLE t_ddl (id bigint NOT NULL, PRIMARY KEY (id))", "t_ddl");
        try (JdbcSinkWriter writer = writer(database, "apply-ddl", "true")) {
            writer.write(List.of(ddl));
            // The batch is written again (the destination was down, for instance). A statement
            // that creates something cannot be applied twice, and that is not a failure: the
            // DDL was applied by the first attempt.
            writer.write(List.of(ddl));
        }
        assertEquals(0, TestDatabases.count(database, SCHEMA, "t_ddl"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a DDL that is broken for good is not written again and again")
    void aDdlThatIsBrokenForGood(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createSchema(database);
        SinkRecord ddl = ddl("ALTER TABLE t_missing ADD COLUMN name varchar(64)", "t_missing");
        try (JdbcSinkWriter writer = writer(database, "apply-ddl", "true")) {
            // The table of the destination does not exist: the DDL will never be applied, so
            // the policy of the landing decides what happens to it.
            NonRetryableException failure = assertThrows(NonRetryableException.class, () -> writer.write(List.of(ddl)));
            assertTrue(failure.getMessage().contains("the DDL cannot be applied"), failure.getMessage());
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a DDL that is skipped is written to the dead letter")
    void aSkippedDdlIsWrittenToTheDeadLetter(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createSchema(database);
        List<SinkRecord> reported = new ArrayList<>();
        SinkRecord ddl = ddl("ALTER TABLE t_missing ADD COLUMN name varchar(64)", "t_missing");
        try (JdbcSinkWriter writer =
                writer(database, (record, reason) -> reported.add(record), "apply-ddl", "true", "ddl-policy", "skip")) {
            writer.write(List.of(ddl));
        }
        assertEquals(1, reported.size(), "the skipped DDL was not reported: " + reported.size());
        assertEquals(ddl, reported.get(0), "the wrong change was reported");
    }
}
