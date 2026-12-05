package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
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

/**
 * The conflict target of the upsert.
 *
 * <p>MySQL has no conflict target in its upsert: {@code ON DUPLICATE KEY UPDATE} looks at every
 * unique key of the table, and it overwrites the row it conflicts with. A row that breaks
 * another unique key of the destination has to be refused, the way it is refused on the
 * databases whose upsert names its conflict target (PostgreSQL and the standard SQL): the row
 * of the destination must not be overwritten.
 */
class JdbcSinkConflictTargetTest {

    private static final String SCHEMA = "cdc_conflict_test";

    private static final String TABLE = "t_order";

    private static final TableSchemaInfo ORDER = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("order_no", ColumnSchema.VARCHAR, 64, 0, 0, 0, false, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false)),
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

    private static JdbcSinkWriter writer(TestDatabases.Database database) throws Exception {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("url", database.url());
        values.put("username", database.username());
        values.put("password", database.password());
        values.put("schema", SCHEMA);
        SinkContext context = new SinkContext("jdbc", "test", List.of(), "", SpiOptions.of(values), null);
        return new JdbcSinkWriter(context);
    }

    /**
     * Creates the table of the destination: a primary key and a unique key on the order number.
     *
     * @param database the database
     * @throws SQLException when the table cannot be created
     */
    private static void createTheTable(TestDatabases.Database database) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement()) {
            statement.execute(
                    mysql
                            ? "CREATE DATABASE IF NOT EXISTS `" + SCHEMA + "`"
                            : "CREATE SCHEMA IF NOT EXISTS \"" + SCHEMA + "\"");
            statement.execute(
                    mysql
                            ? "CREATE TABLE `" + SCHEMA + "`.`" + TABLE
                                    + "` (`id` BIGINT NOT NULL, `order_no` VARCHAR(64) NOT NULL, `amount` DECIMAL(10,2),"
                                    + " PRIMARY KEY (`id`), UNIQUE KEY `uk_order_no` (`order_no`))"
                            : "CREATE TABLE \"" + SCHEMA + "\".\"" + TABLE
                                    + "\" (\"id\" BIGINT NOT NULL, \"order_no\" VARCHAR(64) NOT NULL,"
                                    + " \"amount\" DECIMAL(10,2), PRIMARY KEY (\"id\"))");
            if (!mysql) {
                statement.execute(
                        "CREATE UNIQUE INDEX \"uk_order_no\" ON \"" + SCHEMA + "\".\"" + TABLE + "\" (\"order_no\")");
            }
        }
    }

    /**
     * Inserts a row into the table of the destination, without the sink.
     *
     * @param database the database
     * @param id       the identifier of the row
     * @param orderNo  the order number of the row
     * @param amount   the amount of the row
     * @throws SQLException when the row cannot be inserted
     */
    private static void insertTheRow(TestDatabases.Database database, long id, String orderNo, String amount)
            throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String sql = mysql
                ? "INSERT INTO `" + SCHEMA + "`.`" + TABLE + "` (`id`, `order_no`, `amount`) VALUES (" + id + ", '"
                        + orderNo + "', " + amount + ")"
                : "INSERT INTO \"" + SCHEMA + "\".\"" + TABLE + "\" (\"id\", \"order_no\", \"amount\") VALUES (" + id
                        + ", '" + orderNo + "', " + amount + ")";
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * Reads the rows of the table of the destination.
     *
     * @param database the database
     * @return the rows, the identifier and the order number of each of them
     * @throws SQLException when the table cannot be read
     */
    private static List<String> rows(TestDatabases.Database database) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String sql = mysql
                ? "SELECT `id`, `order_no` FROM `" + SCHEMA + "`.`" + TABLE + "` ORDER BY `id`"
                : "SELECT \"id\", \"order_no\" FROM \"" + SCHEMA + "\".\"" + TABLE + "\" ORDER BY \"id\"";
        List<String> rows = new ArrayList<>();
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                rows.add(rs.getLong(1) + "/" + rs.getString(2));
            }
        }
        return rows;
    }

    private static Map<String, Object> row(long id, String orderNo, String amount) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("order_no", orderNo);
        row.put("amount", new BigDecimal(amount));
        row.put("__cdc_f_ts", 1700000000000L);
        return row;
    }

    private static SinkRecord change(long id, String orderNo, String amount) {
        return new SinkRecord(
                "flink.demo." + TABLE,
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                TABLE,
                "",
                1700000000000L,
                row(id, orderNo, amount),
                ORDER);
    }

    @Test
    @DisplayName("the dialect of MySQL does not name its conflict target")
    void theDialectOfMysqlDoesNotNameItsConflictTarget() {
        assertFalse(new MysqlDialect().addressesConflictTarget(), "MySQL has no conflict target in its upsert");
        assertTrue(new PostgresDialect().addressesConflictTarget(), "PostgreSQL names its conflict target");
        assertTrue(new StandardDialect().addressesConflictTarget(), "the standard SQL names its conflict target");
    }

    @Test
    @DisplayName("the statements of the split write are the same in every database")
    void theStatementsOfTheSplitWrite() {
        MysqlDialect mysql = new MysqlDialect();
        assertEquals(
                "UPDATE `demo`.`t_order` SET `id` = ?, `name` = ? WHERE `id` = ?",
                mysql.updateSql("`demo`.`t_order`", List.of("id", "name"), List.of("id")));
        assertEquals(
                "INSERT INTO `demo`.`t_order` (`id`, `name`) VALUES (?, ?)",
                mysql.insertSql("`demo`.`t_order`", List.of("id", "name")));
        assertEquals(
                "SELECT COUNT(*) FROM `demo`.`t_order` WHERE `id` = ?",
                mysql.existsSql("`demo`.`t_order`", List.of("id")));
    }

    @Test
    @DisplayName("a table with another unique key is told apart from a table without one")
    void theUniqueKeysOfTheTable() {
        DestTable table = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                        new ColumnSchema("order_no", ColumnSchema.VARCHAR, 64, 0, 0, 0, false, false, false)),
                List.of("id"),
                List.of(List.of("id"), List.of("order_no")));

        assertTrue(table.hasUniqueOtherThan(List.of("id")), "the unique key of the order number is not the target");
        assertTrue(
                table.hasUniqueOtherThan(List.of("id", "order_no")),
                "the unique key of the identifier alone is not the target");
        assertTrue(table.hasUniqueOn("order_no"), "the first column of an index is unique on its own");
        assertTrue(table.hasUniqueOn("id"), "the primary key is a unique key as well");

        DestTable single = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                        new ColumnSchema("order_no", ColumnSchema.VARCHAR, 64, 0, 0, 0, false, false, false)),
                List.of("id"),
                List.of(List.of("id")));

        assertFalse(single.hasUniqueOtherThan(List.of("id")), "the primary key is the only unique key");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a row that breaks another unique key is refused and the row of the destination stays")
    void aRowThatBreaksAnotherUniqueKeyIsRefused(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createTheTable(database);
        insertTheRow(database, 1L, "A001", "10.00");

        try (JdbcSinkWriter writer = writer(database)) {
            // the row of the destination holds the order number A001: the row that comes lands
            // on another unique key, and it cannot be written
            NonRetryableException failure =
                    assertThrows(NonRetryableException.class, () -> writer.write(List.of(change(2L, "A001", "20.00"))));
            assertTrue(
                    failure.getMessage().toLowerCase(Locale.ROOT).contains("duplicate")
                            || failure.getMessage().toLowerCase(Locale.ROOT).contains("unique"),
                    "the failure must name the unique key: " + failure.getMessage());
        }

        assertEquals(
                List.of("1/A001"),
                rows(database),
                "the row of the destination was overwritten by the row that could not be written");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a row that breaks no unique key lands")
    void aRowThatBreaksNoUniqueKeyLands(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createTheTable(database);
        insertTheRow(database, 1L, "A001", "10.00");

        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(2L, "B002", "20.00")));
        }

        assertEquals(List.of("1/A001", "2/B002"), rows(database));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the same row written twice leaves one row")
    void theLandingIsIdempotent(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createTheTable(database);

        List<SinkRecord> batch = List.of(change(1L, "A001", "10.00"));
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(batch);
            writer.write(batch);
        }

        assertEquals(List.of("1/A001"), rows(database));
    }
}
