package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogManager;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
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

    /**
     * The handlers of the log that were there before the test.
     */
    private static List<Handler> handlers;

    /**
     * The records of the log of the test.
     */
    private static final List<LogRecord> RECORDS = new ArrayList<>();

    /**
     * Watches the log of the landing.
     *
     * @return the records of the log
     */
    private static List<LogRecord> watchTheLog() {
        Logger root = LogManager.getLogManager().getLogger("");
        handlers = List.of(root.getHandlers());
        RECORDS.clear();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                RECORDS.add(record);
            }

            @Override
            public void flush() {
                // nothing to flush
            }

            @Override
            public void close() {
                // nothing to close
            }
        };
        for (Handler h : handlers) {
            root.removeHandler(h);
        }
        root.addHandler(handler);
        return RECORDS;
    }

    /**
     * Stops the watch of the log of the landing.
     */
    private static void unwatchTheLog() {
        Logger root = LogManager.getLogManager().getLogger("");
        for (Handler h : root.getHandlers()) {
            root.removeHandler(h);
        }
        if (handlers != null) {
            for (Handler h : handlers) {
                root.addHandler(h);
            }
        }
    }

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

    @Test
    @DisplayName("a rename that fails because the table of the new name is there is an error")
    void aRenameThatFailsBecauseTheTableOfTheNewNameIsThereIsAnError() throws Exception {
        connection = new RecordingConnection();
        // MySQL refuses the rename with "Table 'x' already exists"
        connection.failOn("RENAME TABLE", 1050);
        TestWriter writer = new TestWriter(options());

        List<LogRecord> records = watchTheLog();
        try {
            writer.write(List.of(new SinkRecord(
                    "flink.demo.t_order",
                    "",
                    OpType.DDL,
                    "demo",
                    "t_order",
                    "RENAME TABLE `t_order` TO `t_order_v2`",
                    1700000000000L,
                    Map.of())));
        } finally {
            unwatchTheLog();
        }

        assertTrue(
                records.stream()
                        .anyMatch(r -> r.getLevel() == Level.SEVERE
                                && String.valueOf(r.getMessage()).contains("The rename was not applied")),
                "the rename that was not applied is not an error in the log: " + records);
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
