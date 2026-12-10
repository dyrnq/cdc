package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * The DDL that names no table is not applied to the destination.
 *
 * <p>A DDL that names no table ({@code CREATE USER}, {@code CREATE VIEW}, ...) is not a change
 * of the structure of a table. It used to be applied to the destination as it was, so that a
 * {@code CREATE USER} of the source created a user of the destination.
 */
class JdbcSinkWriterObjectDdlTest {

    /**
     * The connection of the landing: the landing opens it while it is built, so it cannot be a
     * field of the test.
     */
    private static RecordingConnection connection;

    @Test
    @DisplayName("a DDL that names no table is not applied to the destination")
    void aDdlThatNamesNoTableIsNotApplied() throws Exception {
        connection = new RecordingConnection();
        TestWriter writer = new TestWriter(options());

        writer.write(List.of(new SinkRecord(
                "flink.demo.ddl",
                "",
                OpType.DDL,
                "demo",
                "",
                "CREATE USER 'x'@'%' IDENTIFIED BY 'p'",
                1700000000000L,
                Map.of())));

        assertTrue(
                connection.statements().isEmpty(),
                "the DDL was applied to the destination: " + connection.statements());
    }

    @Test
    @DisplayName("the DDL of a database is not applied to the destination")
    void theDdlOfADatabaseIsNotApplied() throws Exception {
        connection = new RecordingConnection();
        TestWriter writer = new TestWriter(options());

        writer.write(List.of(new SinkRecord(
                "flink.demo.ddl", "", OpType.DDL, "demo", "", "CREATE DATABASE `demo`", 1700000000000L, Map.of())));

        assertTrue(
                connection.statements().isEmpty(),
                "the DDL of a database was applied to the destination: " + connection.statements());
    }

    private static JdbcSinkOptions options() {
        return JdbcSinkOptions.from(SpiOptions.of(Map.of("url", "jdbc:test:landing", "apply-ddl", "true")));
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
            return new StandardDialect();
        }
    }
}
