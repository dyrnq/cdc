package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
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
    private static FakeConnection connection;

    @Test
    @DisplayName("a DDL that names no table is not applied to the destination")
    void aDdlThatNamesNoTableIsNotApplied() throws Exception {
        connection = new FakeConnection();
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

        assertTrue(connection.statements.isEmpty(), "the DDL was applied to the destination: " + connection.statements);
    }

    @Test
    @DisplayName("the DDL of a database is not applied to the destination")
    void theDdlOfADatabaseIsNotApplied() throws Exception {
        connection = new FakeConnection();
        TestWriter writer = new TestWriter(options());

        writer.write(List.of(new SinkRecord(
                "flink.demo.ddl", "", OpType.DDL, "demo", "", "CREATE DATABASE `demo`", 1700000000000L, Map.of())));

        assertTrue(
                connection.statements.isEmpty(),
                "the DDL of a database was applied to the destination: " + connection.statements);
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

    /**
     * A connection that remembers the statements that were executed on it.
     */
    private static final class FakeConnection {

        /**
         * The statements that were executed on the connection.
         */
        private final List<String> statements = new ArrayList<>();

        /**
         * Whether the connection was closed.
         */
        private boolean closed;

        /**
         * The connection itself: it is the same object for the whole life of the fake one.
         */
        private final Connection proxy = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (p, method, args) -> {
                    switch (method.getName()) {
                        case "isClosed":
                            return closed;
                        case "isValid":
                            return !closed;
                        case "close":
                            closed = true;
                            return null;
                        case "getAutoCommit":
                            return Boolean.TRUE;
                        case "setAutoCommit":
                        case "commit":
                        case "rollback":
                            return null;
                        case "createStatement":
                            return statement();
                        case "prepareStatement":
                            return preparedStatement();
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

        /**
         * @return the connection
         */
        Connection connection() {
            return proxy;
        }

        /**
         * A prepared statement: it answers that the schema of the destination exists, so that
         * the landing does not try to create it.
         *
         * @return the statement
         */
        private Statement preparedStatement() {
            return (java.sql.PreparedStatement) Proxy.newProxyInstance(
                    java.sql.PreparedStatement.class.getClassLoader(),
                    new Class<?>[] {java.sql.PreparedStatement.class},
                    (p, method, args) -> {
                        switch (method.getName()) {
                            case "executeQuery":
                                return resultSet();
                            case "setString":
                            case "close":
                                return null;
                            case "toString":
                                return "the fake prepared statement";
                            case "hashCode":
                                return System.identityHashCode(p);
                            case "equals":
                                return p == args[0];
                            default:
                                return null;
                        }
                    });
        }

        /**
         * A result set that holds one row: the schema of the destination exists.
         *
         * @return the result set
         */
        private java.sql.ResultSet resultSet() {
            return (java.sql.ResultSet) Proxy.newProxyInstance(
                    java.sql.ResultSet.class.getClassLoader(),
                    new Class<?>[] {java.sql.ResultSet.class},
                    (p, method, args) -> {
                        switch (method.getName()) {
                            case "next":
                                return Boolean.TRUE;
                            case "close":
                                return null;
                            case "toString":
                                return "the fake result set";
                            case "hashCode":
                                return System.identityHashCode(p);
                            case "equals":
                                return p == args[0];
                            default:
                                return null;
                        }
                    });
        }

        /**
         * A statement that remembers what was executed on it.
         *
         * @return the statement
         */
        private Statement statement() {
            return (Statement) Proxy.newProxyInstance(
                    Statement.class.getClassLoader(), new Class<?>[] {Statement.class}, (p, method, args) -> {
                        switch (method.getName()) {
                            case "execute":
                                statements.add(String.valueOf(args[0]));
                                return Boolean.TRUE;
                            case "close":
                                return null;
                            case "toString":
                                return "the fake statement";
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
}
