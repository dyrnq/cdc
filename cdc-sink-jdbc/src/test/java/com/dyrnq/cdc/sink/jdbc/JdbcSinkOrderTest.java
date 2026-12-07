package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * Tests of the order in which the changes of a batch are written.
 *
 * <p>A transaction of the source may touch several tables, and the order of its changes is a
 * part of it: a change that inserts a row that refers to a row of another table is only legal
 * when the row it refers to is written first. The landing therefore writes the changes in the
 * order of the binlog, and the changes of a table that follow each other are written together.
 *
 * <p>They do not need a database: the landing of the tests records the changes it writes instead
 * of writing them.
 */
class JdbcSinkOrderTest {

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

    /**
     * The schema of a table of the test of the DDL.
     */
    private static final TableSchemaInfo ORDER = new TableSchemaInfo(
            List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of("id"));

    @Test
    @DisplayName("the changes of a transaction that touches several tables keep the order of the binlog")
    void theChangesOfATransactionThatTouchesSeveralTablesKeepTheOrder() throws Exception {
        // The transaction of the source deletes a child, inserts the parent that the new child
        // refers to, and inserts the child. The parent has to be written before the child that
        // refers to it, or the destination refuses the child.
        OrderWriter writer = writer();
        writer.write(List.of(
                change(OpType.DELETE, "child", Map.of("id", 1L, "parent_id", 1L), CHILD),
                change(OpType.INSERT, "parent", Map.of("id", 2L), PARENT),
                change(OpType.INSERT, "child", Map.of("id", 2L, "parent_id", 2L), CHILD)));

        assertEquals(
                List.of("DELETE child", "INSERT parent", "INSERT child"),
                writer.steps,
                "the changes are not written in the order of the binlog");
    }

    @Test
    @DisplayName("the changes of a table that follow each other are written together")
    void theChangesOfATableThatFollowEachOtherAreWrittenTogether() throws Exception {
        OrderWriter writer = writer();
        writer.write(List.of(
                change(OpType.INSERT, "child", Map.of("id", 1L, "parent_id", 1L), CHILD),
                change(OpType.INSERT, "child", Map.of("id", 2L, "parent_id", 1L), CHILD),
                change(OpType.INSERT, "child", Map.of("id", 3L, "parent_id", 1L), CHILD)));

        assertEquals(
                List.of("child"),
                writer.groups,
                "the changes of a table are not written together: they are written one by one");
        assertEquals(
                List.of("INSERT child", "INSERT child", "INSERT child"),
                writer.steps,
                "the changes are not written in the order of the binlog");
    }

    @Test
    @DisplayName("the DDL of a table is applied where it stands")
    void theDdlOfATableIsAppliedWhereItStands() throws Exception {
        // The transaction of the source inserts a row, inserts a row of another table and then
        // alters the first table: the DDL is applied between the two inserts, not before the
        // second one.
        OrderWriter writer = writer();
        writer.write(List.of(
                change(OpType.INSERT, "t_order", Map.of("id", 1L), ORDER),
                change(OpType.INSERT, "t_item", Map.of("id", 1L), ORDER),
                ddl("t_order", "ALTER TABLE t_order ADD COLUMN x INT")));

        assertEquals(
                List.of("INSERT t_order", "INSERT t_item", "DDL t_order"),
                writer.steps,
                "the DDL is not applied where it stands");
        assertEquals(List.of("t_order", "t_item", "t_order"), writer.groups, "the DDL is not applied where it stands");
    }

    private static OrderWriter writer() throws Exception {
        JdbcSinkOptions options = JdbcSinkOptions.from(SpiOptions.of(Map.of("url", "jdbc:test:order")));
        return new OrderWriter(options);
    }

    private static SinkRecord change(OpType op, String table, Map<String, Object> row, TableSchemaInfo schema) {
        return new SinkRecord(
                "flink.demo." + table,
                String.valueOf(row.get("id")),
                op,
                "demo",
                table,
                "",
                1700000000000L,
                row,
                schema);
    }

    private static SinkRecord ddl(String table, String statement) {
        return new SinkRecord(
                "flink.demo." + table,
                "",
                OpType.DDL,
                "demo",
                table,
                statement,
                1700000000000L,
                Map.of(),
                TableSchemaInfo.empty());
    }

    /**
     * The landing of the tests: it does not talk to a database, it records the changes that it
     * writes instead of writing them.
     */
    private static final class OrderWriter extends JdbcSinkWriter {

        /**
         * The changes that were written, in the order they were written.
         */
        private final List<String> steps = new ArrayList<>();

        /**
         * The tables of the changes that were written, in the order they were written: a table
         * that is here twice was written twice.
         */
        private final List<String> groups = new ArrayList<>();

        OrderWriter(JdbcSinkOptions options) throws Exception {
            super(options, null);
        }

        @Override
        protected Connection connect(JdbcSinkOptions options) {
            return fakeConnection();
        }

        @Override
        protected JdbcDialect detectDialect(Connection connection, JdbcSinkOptions options) {
            return new StandardDialect();
        }

        @Override
        protected DestTable ensureTable(Connection conn, String schema, String table, TableSchemaInfo source) {
            return new DestTable(
                    schema, table, schema + "." + table, source.columns(), source.primaryKeys(), List.of());
        }

        @Override
        protected void land(Connection conn, String schema, String table, List<Action> actions) {
            if (actions == null || actions.isEmpty()) {
                return;
            }
            groups.add(table);
            for (Action action : actions) {
                steps.add(action.record.op().name() + " " + table);
            }
        }

        @Override
        protected void applyDdl(Connection conn, SinkRecord record, Group group) {
            steps.add("DDL " + group.table);
            groups.add(group.table);
        }
    }

    /**
     * A connection that does nothing: the landing of the tests does not talk to a database.
     *
     * @return the connection
     */
    private static Connection fakeConnection() {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (p, method, args) -> {
                    switch (method.getName()) {
                        case "isClosed":
                            return Boolean.FALSE;
                        case "isValid":
                            return Boolean.TRUE;
                        case "getAutoCommit":
                            return Boolean.TRUE;
                        case "toString":
                            return "the fake connection";
                        case "hashCode":
                            return System.identityHashCode(p);
                        case "equals":
                            return p == args[0];
                        default:
                            return null;
                    }
                });
    }
}
