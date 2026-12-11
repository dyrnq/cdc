package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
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
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * A rename whose new name is in the destination already.
 *
 * <p>The rows of the new name of a table travel on the topic of the new name, and the rename
 * travels on the topic of the old one: the sink reads the two topics in any order, so the table
 * of the new name may be in the destination before the rename is read.
 *
 * <p>The rename used to fail then (the table of the new name was there already), and the failure
 * was swallowed: a table that exists is a failure that the sink reads as "the DDL was applied
 * already". The destination held two tables where the source holds one.
 *
 * <p>The tables of the destination are reconciled now: the rows of the old table are copied into
 * the table of the new name (the rows of the new name are the newer ones, they win when the two
 * tables have a row with the same key) and the table of the old name is dropped.
 */
class JdbcSinkRenameReconcileTest {

    private static final String SCHEMA = "cdc_rename_reconcile_test";

    private static final String OLD_TABLE = "t_order";

    private static final String NEW_TABLE = "t_order_v2";

    private static final TableSchemaInfo ORDER = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false)),
            List.of("id"));

    static Stream<TestDatabases.Database> databases() {
        return TestDatabases.all().stream();
    }

    @BeforeEach
    void setUp() {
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
        values.put("apply-ddl", "true");
        SinkContext context = new SinkContext("jdbc", "test", List.of(), "", SpiOptions.of(values), null);
        return new JdbcSinkWriter(context);
    }

    /**
     * A change of a row of a table of the source.
     *
     * @param table the name of the table of the source
     * @param id    the identifier of the row
     * @param name  the name of the row
     * @return the change
     */
    private static SinkRecord change(String table, long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("__cdc_f_ts", 1700000000000L);
        return new SinkRecord(
                "flink.demo." + table,
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                table,
                "",
                1700000000000L,
                row,
                ORDER);
    }

    /**
     * The rename of a table of the source.
     *
     * @return the change
     */
    private static SinkRecord rename() {
        return new SinkRecord(
                "flink.demo." + OLD_TABLE,
                null,
                OpType.DDL,
                "demo",
                OLD_TABLE,
                "RENAME TABLE " + OLD_TABLE + " TO " + NEW_TABLE,
                1700000000000L,
                Map.of());
    }

    /**
     * A rename that names several tables at a time.
     *
     * @param table the name of the table of the source the rename is published on
     * @param ddl   the statement of the rename
     * @return the change
     */
    private static SinkRecord rename(String table, String ddl) {
        return new SinkRecord("flink.demo." + table, null, OpType.DDL, "demo", table, ddl, 1700000000000L, Map.of());
    }

    /**
     * The names of the tables of the destination.
     *
     * @param database the database
     * @return the names of the tables
     * @throws SQLException when the tables cannot be read
     */
    private static List<String> tables(TestDatabases.Database database) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String sql = mysql
                ? "SELECT `TABLE_NAME` FROM information_schema.`TABLES` WHERE `TABLE_SCHEMA` = '" + SCHEMA + "'"
                : "SELECT table_name FROM information_schema.tables WHERE table_schema = '" + SCHEMA + "'";
        List<String> names = new ArrayList<>();
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                names.add(rs.getString(1));
            }
        }
        return names;
    }

    /**
     * The rows of a table of the destination.
     *
     * @param database the database
     * @param table    the name of the table
     * @return the rows, the identifier and the name of each of them
     * @throws SQLException when the table cannot be read
     */
    private static List<String> rows(TestDatabases.Database database, String table) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String name = mysql ? "`" + SCHEMA + "`.`" + table + "`" : "\"" + SCHEMA + "\".\"" + table + "\"";
        List<String> rows = new ArrayList<>();
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement();
                ResultSet rs = statement.executeQuery("SELECT id, name FROM " + name + " ORDER BY id")) {
            while (rs.next()) {
                rows.add(rs.getLong(1) + "/" + rs.getString(2));
            }
        }
        return rows;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the rows of the old table are copied into the table of the new name")
    void theRowsOfTheOldTableAreCopiedIntoTheTableOfTheNewName(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);

        try (JdbcSinkWriter writer = writer(database)) {
            // the rows of the old name of the table are landed first
            writer.write(List.of(change(OLD_TABLE, 1L, "the first row"), change(OLD_TABLE, 2L, "the old row")));
            // the rows of the new name of the table are landed before the rename is read
            writer.write(List.of(change(NEW_TABLE, 2L, "the new row")));
            // the rename is read afterwards: the table of the new name is in the destination
            // already
            writer.write(List.of(rename()));
        }

        assertEquals(
                List.of(NEW_TABLE), tables(database), "the destination holds a table that the source does not have");
        assertEquals(
                List.of("1/the first row", "2/the new row"),
                rows(database, NEW_TABLE),
                "the rows of the two tables were not merged, and the row of the new name did not win");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a rename that was applied already does not fail")
    void aRenameThatWasAppliedAlreadyDoesNotFail(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);

        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(OLD_TABLE, 1L, "the first row")));
            // the rename is applied
            writer.write(List.of(rename()));
            // the batch is written again (the destination was down): the rename is applied again,
            // and the table of the old name is not there any more
            writer.write(List.of(rename()));
        }

        assertEquals(
                List.of(NEW_TABLE), tables(database), "the destination holds a table that the source does not have");
        assertEquals(
                List.of("1/the first row"),
                rows(database, NEW_TABLE),
                "the row of the source did not land in the table of the new name");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a rename that names several tables is applied as a whole")
    void aRenameThatNamesSeveralTablesIsAppliedAsAWhole(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);

        String other = "t_order_b";
        String otherNew = "t_order_c";
        try (JdbcSinkWriter writer = writer(database)) {
            writer.write(List.of(change(OLD_TABLE, 1L, "the first row"), change(other, 2L, "the second row")));
            // the rename is applied
            writer.write(List.of(rename(
                    OLD_TABLE, "RENAME TABLE " + OLD_TABLE + " TO " + NEW_TABLE + ", " + other + " TO " + otherNew)));
            // the batch is written again (the destination was down): the whole statement was
            // applied already, and the tables are not renamed a second time
            writer.write(List.of(rename(
                    OLD_TABLE, "RENAME TABLE " + OLD_TABLE + " TO " + NEW_TABLE + ", " + other + " TO " + otherNew)));
        }

        assertEquals(
                Stream.of(NEW_TABLE, otherNew).sorted().toList(),
                tables(database).stream().sorted().toList(),
                "the destination holds a table that the source does not have");
        assertEquals(
                List.of("1/the first row"),
                rows(database, NEW_TABLE),
                "the row of the source did not land in the table of the new name");
        assertEquals(
                List.of("2/the second row"),
                rows(database, otherNew),
                "the row of the source did not land in the table of the new name");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a rename that gives the name of a table to another one is applied by the statement")
    void aRenameThatGivesTheNameOfATableToAnotherOneIsAppliedByTheStatement(TestDatabases.Database database)
            throws Exception {
        assumeAvailable(database);

        String third = "t_order_v3";
        try (JdbcSinkWriter writer = writer(database)) {
            // the rows of the two tables of the rename are landed first
            writer.write(List.of(change(OLD_TABLE, 1L, "the first row"), change(NEW_TABLE, 2L, "the second row")));
            // the rows of the new name of the last table of the rename are landed too: they
            // travel on the topic of that name, so the sink may read them before the rename
            writer.write(List.of(change(third, 2L, "the second row")));
            writer.write(List.of(rename(
                    OLD_TABLE, "RENAME TABLE " + OLD_TABLE + " TO " + NEW_TABLE + ", " + NEW_TABLE + " TO " + third)));
        }

        assertEquals(
                Stream.of(NEW_TABLE, third).sorted().toList(),
                tables(database).stream().sorted().toList(),
                "the destination holds a table that the source does not have");
        assertEquals(
                List.of("1/the first row"),
                rows(database, NEW_TABLE),
                "the row of the source did not land in the table of the new name");
        assertEquals(
                List.of("2/the second row"),
                rows(database, third),
                "the rows of the two names of the table were not merged");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a rename that gives the name of a table to another one is applied in the order that frees the name")
    void aRenameThatGivesTheNameOfATableToAnotherOneIsAppliedInTheOrderThatFreesTheName(TestDatabases.Database database)
            throws Exception {
        assumeAvailable(database);

        String third = "t_order_v3";
        try (JdbcSinkWriter writer = writer(database)) {
            // the rows of the two tables of the rename are landed first
            writer.write(List.of(change(OLD_TABLE, 1L, "the first row"), change(NEW_TABLE, 2L, "the second row")));
            // the rename gives the name of the second table to the first one: the table of the new
            // name of the last pair is not in the destination, so the statement has to move the
            // table of that name away before it takes it
            writer.write(List.of(rename(
                    OLD_TABLE, "RENAME TABLE " + OLD_TABLE + " TO " + NEW_TABLE + ", " + NEW_TABLE + " TO " + third)));
        }

        assertEquals(
                Stream.of(NEW_TABLE, third).sorted().toList(),
                tables(database).stream().sorted().toList(),
                "the destination holds a table that the source does not have");
        assertEquals(
                List.of("1/the first row"),
                rows(database, NEW_TABLE),
                "the row of the source did not land in the table of the new name");
        assertEquals(
                List.of("2/the second row"),
                rows(database, third),
                "the rows of the two names of the table were not merged");
    }

    @Test
    @DisplayName("the merge of the rows does not overwrite the rows of the target")
    void theMergeOfTheRowsDoesNotOverwriteTheRowsOfTheTarget() {
        String sql = new MysqlDialect()
                .mergeRowsSql("landing", "t_order_v2", "t_order", List.of("id", "name"), List.of("id"));

        assertTrue(
                sql.startsWith("INSERT INTO `landing`.`t_order_v2` (`id`, `name`)"
                        + " SELECT `landing`.`t_order`.`id`, `landing`.`t_order`.`name`"
                        + " FROM `landing`.`t_order`"),
                "the merge does not read the rows of the old table: " + sql);
        assertTrue(
                sql.endsWith("ON DUPLICATE KEY UPDATE `landing`.`t_order_v2`.`id` = `landing`.`t_order_v2`.`id`"),
                "the merge overwrites the rows of the target: " + sql);
    }

    @Test
    @DisplayName("the rename of PostgreSQL renames one table at a time")
    void theRenameOfPostgresRenamesOneTableAtATime() {
        List<String> statements =
                new PostgresDialect().renameTableSql("landing", List.of(new RenamePair("t_order", "t_order_v2")));

        assertEquals(
                List.of("ALTER TABLE \"landing\".\"t_order\" RENAME TO \"t_order_v2\""),
                statements,
                "the table of PostgreSQL was not renamed");
    }
}
