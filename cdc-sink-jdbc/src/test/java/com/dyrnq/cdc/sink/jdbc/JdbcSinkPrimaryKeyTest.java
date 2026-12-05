package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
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
 * The primary key of the table of the destination is the one of the source.
 *
 * <p>The upsert needs a conflict target, and the conflict target is the primary key of the source:
 * a table of the destination whose primary key is another one cannot be written at all
 * (PostgreSQL), and the rows of the source that collide with it are refused (MySQL, whose upsert
 * looks at every unique key of the table).
 *
 * <p>The landing aligns the constraint of the destination with the one of the source, whether the
 * DDL of the source is applied or not: the DDL of the source comes before the rows it changes in
 * the binlog, so a constraint that does not match when a row is written is not fixed by any DDL
 * afterwards.
 */
class JdbcSinkPrimaryKeyTest {

    private static final String SCHEMA = "cdc_primary_key_test";

    private static final String TABLE = "t_order";

    private static final TableSchemaInfo ORDER = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false)),
            List.of("id"));

    /**
     * The statements that the landing executed, in the order of the calls.
     */
    private static final List<String> STATEMENTS = new ArrayList<>();

    static Stream<TestDatabases.Database> databases() {
        return TestDatabases.all().stream();
    }

    @BeforeEach
    void setUp() {
        STATEMENTS.clear();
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
        Map<String, String> values = new LinkedHashMap<>();
        values.put("url", database.url());
        values.put("username", database.username());
        values.put("password", database.password());
        values.put("schema", SCHEMA);
        for (int i = 0; i < options.length; i += 2) {
            values.put(options[i], options[i + 1]);
        }
        SinkContext context = new SinkContext("jdbc", "test", List.of(), "", SpiOptions.of(values), null);
        return new JdbcSinkWriter(context);
    }

    private static JdbcSinkOptions options(boolean applyDdl) {
        return JdbcSinkOptions.from(
                SpiOptions.of(Map.of("url", "jdbc:test:landing", "apply-ddl", String.valueOf(applyDdl))));
    }

    /**
     * Creates the table of the destination: its primary key is the name of the row, not the
     * identifier of the source.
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
                                    + "` (`id` BIGINT NOT NULL, `name` VARCHAR(64), PRIMARY KEY (`name`))"
                            : "CREATE TABLE \"" + SCHEMA + "\".\"" + TABLE
                                    + "\" (\"id\" BIGINT NOT NULL, \"name\" VARCHAR(64), PRIMARY KEY (\"name\"))");
        }
    }

    /**
     * Reads the columns of the primary key of the table of the destination.
     *
     * @param database the database
     * @return the columns of the key, in the order of the key
     * @throws SQLException when the table cannot be read
     */
    private static List<String> primaryKeys(TestDatabases.Database database) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String sql = mysql
                ? "SELECT `COLUMN_NAME` FROM information_schema.`KEY_COLUMN_USAGE`"
                        + " WHERE `TABLE_SCHEMA` = '" + SCHEMA + "' AND `TABLE_NAME` = '" + TABLE
                        + "' AND `CONSTRAINT_NAME` = 'PRIMARY' ORDER BY `ORDINAL_POSITION`"
                : "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid"
                        + " AND a.attnum = ANY(i.indkey) WHERE i.indrelid = '\"" + SCHEMA + "\".\"" + TABLE
                        + "\"'::regclass AND i.indisprimary ORDER BY a.attnum";
        List<String> keys = new ArrayList<>();
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                keys.add(rs.getString(1));
            }
        }
        return keys;
    }

    /**
     * Reads the rows of the table of the destination.
     *
     * @param database the database
     * @return the rows, the identifier and the name of each of them
     * @throws SQLException when the table cannot be read
     */
    private static List<String> rows(TestDatabases.Database database) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String sql = mysql
                ? "SELECT `id`, `name` FROM `" + SCHEMA + "`.`" + TABLE + "` ORDER BY `id`"
                : "SELECT \"id\", \"name\" FROM \"" + SCHEMA + "\".\"" + TABLE + "\" ORDER BY \"id\"";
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

    /**
     * The columns of the table of the destination.
     *
     * @param database the database
     * @return the names of the columns
     * @throws SQLException when the table cannot be read
     */
    private static List<String> columns(TestDatabases.Database database) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String sql = mysql
                ? "SELECT `COLUMN_NAME` FROM information_schema.`COLUMNS`" + " WHERE `TABLE_SCHEMA` = '" + SCHEMA
                        + "' AND `TABLE_NAME` = '" + TABLE + "'"
                : "SELECT a.attname FROM pg_attribute a WHERE a.attrelid = '\"" + SCHEMA + "\".\"" + TABLE
                        + "\"'::regclass AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum";
        List<String> columns = new ArrayList<>();
        try (Connection c = TestDatabases.connect(database);
                Statement statement = c.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                columns.add(rs.getString(1));
            }
        }
        return columns;
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("__cdc_f_ts", 1700000000000L);
        return row;
    }

    private static SinkRecord change(long id, String name) {
        return new SinkRecord(
                "flink.demo." + TABLE,
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                TABLE,
                "",
                1700000000000L,
                row(id, name),
                ORDER);
    }

    private static SinkRecord ddl(String statement) {
        return new SinkRecord(
                "flink.demo." + TABLE, null, OpType.DDL, "demo", TABLE, statement, 1700000000000L, Map.of());
    }

    @Test
    @DisplayName("the primary key of the destination is the one of the source")
    void thePrimaryKeyOfTheDestinationIsTheOneOfTheSource() throws Exception {
        TestWriter writer = new TestWriter(options(true));
        DestTable dest = new DestTable(
                "demo",
                TABLE,
                "\"demo\".\"t_order\"",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false)),
                List.of("name"),
                List.of(List.of("name")));

        writer.syncKey(writer.connection(), dest, ORDER);

        assertEquals(
                List.of(
                        "ALTER TABLE \"demo\".\"t_order\" DROP PRIMARY KEY",
                        "ALTER TABLE \"demo\".\"t_order\" ADD PRIMARY KEY (\"id\")"),
                STATEMENTS,
                "the constraint of the destination was not aligned with the one of the source");
    }

    @Test
    @DisplayName("the primary key that is the one of the source is not touched")
    void thePrimaryKeyThatIsTheOneOfTheSourceIsNotTouched() throws Exception {
        TestWriter writer = new TestWriter(options(true));
        DestTable dest = new DestTable(
                "demo",
                TABLE,
                "\"demo\".\"t_order\"",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false)),
                List.of("id"),
                List.of(List.of("id")));

        writer.syncKey(writer.connection(), dest, ORDER);

        assertEquals(List.of(), STATEMENTS, "the constraint of the destination was rewritten");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a row lands in a table whose primary key is not the one of the source")
    void aRowLandsInATableWhosePrimaryKeyIsNotTheOneOfTheSource(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createTheTable(database);

        try (JdbcSinkWriter writer = writer(database, "apply-ddl", "true")) {
            writer.write(List.of(change(1L, "first")));
        }

        assertEquals(List.of("id"), primaryKeys(database), "the constraint of the destination was not aligned");
        assertEquals(List.of("1/first"), rows(database), "the row did not land");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the rows that the source allows land in a table whose primary key is not the one of the source")
    void theRowsThatTheSourceAllowsLand(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createTheTable(database);

        try (JdbcSinkWriter writer = writer(database, "apply-ddl", "true")) {
            // the primary key of the source is the identifier: the two rows are different rows,
            // even though they carry the same name
            writer.write(List.of(change(1L, "first")));
            writer.write(List.of(change(2L, "first")));
        }

        assertEquals(List.of("id"), primaryKeys(database), "the constraint of the destination was not aligned");
        assertEquals(List.of("1/first", "2/first"), rows(database), "a row of the source did not land");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the DDL of the source is applied when the primary key is aligned")
    void theDdlOfTheSourceIsAppliedWhenThePrimaryKeyIsAligned(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        createTheTable(database);

        try (JdbcSinkWriter writer = writer(database, "apply-ddl", "true")) {
            writer.write(List.of(change(1L, "first")));
            writer.write(List.of(ddl("ALTER TABLE " + TABLE + " ADD COLUMN extra varchar(32)")));
        }

        assertTrue(columns(database).contains("extra"), "the DDL of the source was not applied: " + columns(database));
    }

    /**
     * The landing of the unit tests: it does not talk to a database, the connection is a fake one
     * that remembers the statements it executes.
     */
    private static final class TestWriter extends JdbcSinkWriter {

        TestWriter(JdbcSinkOptions options) throws Exception {
            super(options, null);
        }

        @Override
        protected Connection connect(JdbcSinkOptions options) {
            return (Connection) Proxy.newProxyInstance(
                    JdbcSinkPrimaryKeyTest.class.getClassLoader(),
                    new Class<?>[] {Connection.class},
                    (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "createStatement":
                                return Proxy.newProxyInstance(
                                        JdbcSinkPrimaryKeyTest.class.getClassLoader(),
                                        new Class<?>[] {Statement.class},
                                        (statement, statementMethod, statementArgs) -> {
                                            if ("execute".equals(statementMethod.getName())) {
                                                STATEMENTS.add(String.valueOf(statementArgs[0]));
                                                return true;
                                            }
                                            if ("toString".equals(statementMethod.getName())) {
                                                return "the statement of the test";
                                            }
                                            if ("hashCode".equals(statementMethod.getName())) {
                                                return System.identityHashCode(statement);
                                            }
                                            if ("equals".equals(statementMethod.getName())) {
                                                return statement == statementArgs[0];
                                            }
                                            return null;
                                        });
                            case "isClosed":
                                return false;
                            case "isValid":
                                return true;
                            case "getAutoCommit":
                                return true;
                            case "toString":
                                return "the connection of the test";
                            case "hashCode":
                                return System.identityHashCode(proxy);
                            case "equals":
                                return proxy == args[0];
                            default:
                                return null;
                        }
                    });
        }

        @Override
        protected JdbcDialect detectDialect(Connection connection, JdbcSinkOptions options) {
            return new StandardDialect();
        }
    }
}
