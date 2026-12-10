package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * Every table of a rename is renamed in the destination.
 *
 * <p>A rename may name several tables at a time: {@code RENAME TABLE a TO b, c TO d}. Only the
 * first name used to be rewritten, so the destination renamed a table that was not there, and
 * the rows of the other tables landed in a table that did not exist.
 */
class JdbcSinkWriterRenameTest {

    /**
     * The connection of the landing: the landing opens it while it is built, so it cannot be a
     * field of the test.
     */
    private static RecordingConnection connection;

    @Test
    @DisplayName("every table of a rename is renamed in the destination")
    void everyTableOfARenameIsRenamed() throws Exception {
        connection = new RecordingConnection();
        TestWriter writer = new TestWriter(options());

        writer.write(List.of(new SinkRecord(
                "flink.demo.t_order",
                "",
                OpType.DDL,
                "demo",
                "t_order",
                "RENAME TABLE `t_order` TO `t_order_v2`, `t_customer` TO `t_customer_v2`",
                1700000000000L,
                Map.of())));

        assertEquals(
                List.of("RENAME TABLE `landing`.`p_t_order` TO `landing`.`p_t_order_v2`, "
                        + "`landing`.`p_t_customer` TO `landing`.`p_t_customer_v2`"),
                connection.statements(),
                "the tables of the rename were not all renamed in the destination");
    }

    @Test
    @DisplayName("the table of a rename is renamed in the destination")
    void theTableOfARenameIsRenamed() throws Exception {
        connection = new RecordingConnection();
        TestWriter writer = new TestWriter(options());

        writer.write(List.of(new SinkRecord(
                "flink.demo.t_order",
                "",
                OpType.DDL,
                "demo",
                "t_order",
                "RENAME TABLE `t_order` TO `t_order_v2`",
                1700000000000L,
                Map.of())));

        assertEquals(
                List.of("RENAME TABLE `landing`.`p_t_order` TO `landing`.`p_t_order_v2`"),
                connection.statements(),
                "the table of the rename was not renamed in the destination");
    }

    private static JdbcSinkOptions options() {
        return JdbcSinkOptions.from(SpiOptions.of(
                Map.of("url", "jdbc:test:landing", "apply-ddl", "true", "schema", "landing", "table-prefix", "p_")));
    }

    /**
     * The landing of the tests: it does not talk to a database, the connection is the fake one of
     * the test, and it remembers the statements that were executed.
     */
    private static final class TestWriter extends JdbcSinkWriter {

        TestWriter(JdbcSinkOptions options) throws Exception {
            super(options, null);
        }

        @Override
        protected Connection connect(JdbcSinkOptions options) {
            return connection.connection();
        }

        @Override
        protected JdbcDialect detectDialect(Connection connection, JdbcSinkOptions options) {
            return new MysqlDialect();
        }
    }
}
