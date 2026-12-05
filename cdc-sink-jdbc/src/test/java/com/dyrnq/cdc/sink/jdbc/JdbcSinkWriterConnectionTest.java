package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The connection of the landing is not leaked.
 *
 * <p>When the connection to the destination breaks (the database restarts, the network hiccups),
 * a new one is opened. The broken one still holds a socket (a file descriptor), so it has to be
 * closed: dropping it without closing it leaks one on every break, and the process runs out of
 * them after a while.
 */
class JdbcSinkWriterConnectionTest {

    /**
     * The connections that the landing opens, in the order of the calls.
     */
    private static final Deque<FakeConnection> CONNECTIONS = new ArrayDeque<>();

    @BeforeEach
    void setUp() {
        CONNECTIONS.clear();
    }

    @Test
    @DisplayName("a broken connection is closed when it is replaced")
    void aBrokenConnectionIsClosedWhenItIsReplaced() throws Exception {
        FakeConnection broken = new FakeConnection(false);
        FakeConnection fresh = new FakeConnection(true);
        CONNECTIONS.add(broken);
        CONNECTIONS.add(fresh);

        TestWriter writer = new TestWriter(options());

        assertSame(fresh.connection(), writer.connection(), "the broken connection was not replaced");
        assertTrue(broken.closed, "the broken connection was not closed");
        assertFalse(fresh.closed, "the connection that is used was closed");
    }

    @Test
    @DisplayName("a connection that cannot be closed does not stop the new one from being opened")
    void aConnectionThatCannotBeClosedDoesNotStopTheNewOneFromBeingOpened() throws Exception {
        FakeConnection broken = new FakeConnection(false);
        broken.failOnClose = true;
        FakeConnection fresh = new FakeConnection(true);
        CONNECTIONS.add(broken);
        CONNECTIONS.add(fresh);

        TestWriter writer = new TestWriter(options());

        assertSame(fresh.connection(), writer.connection(), "the broken connection was not replaced");
        assertFalse(broken.closed, "the connection that could not be closed was closed");
    }

    @Test
    @DisplayName("a connection that works is neither replaced nor closed")
    void aConnectionThatWorksIsNeitherReplacedNorClosed() throws Exception {
        FakeConnection working = new FakeConnection(true);
        CONNECTIONS.add(working);

        TestWriter writer = new TestWriter(options());

        assertSame(working.connection(), writer.connection());
        assertSame(working.connection(), writer.connection());
        assertFalse(working.closed, "the connection that is used was closed");
        assertTrue(CONNECTIONS.isEmpty(), "another connection was opened");
    }

    private static JdbcSinkOptions options() {
        return JdbcSinkOptions.from(SpiOptions.of(Map.of("url", "jdbc:test:landing")));
    }

    /**
     * The landing of the tests: it does not talk to a database, the connections are the fake ones
     * of the test.
     */
    private static class TestWriter extends JdbcSinkWriter {

        TestWriter(JdbcSinkOptions options) throws Exception {
            super(options, null);
        }

        @Override
        protected Connection connect(JdbcSinkOptions options) {
            FakeConnection conn = CONNECTIONS.poll();
            if (conn == null) {
                throw new IllegalStateException("the test did not prepare a connection");
            }
            return conn.connection();
        }

        @Override
        protected JdbcDialect detectDialect(Connection connection, JdbcSinkOptions options) {
            return new StandardDialect();
        }
    }

    /**
     * A connection that answers what the landing asks it, and that remembers whether it was
     * closed.
     */
    private static final class FakeConnection {

        /**
         * Whether the connection works.
         */
        private final boolean valid;

        /**
         * Whether the connection was closed.
         */
        private boolean closed;

        /**
         * Whether the close of the connection fails.
         */
        private boolean failOnClose;

        /**
         * The connection itself: it is the same object for the whole life of the fake one.
         */
        private final Connection proxy;

        FakeConnection(boolean valid) {
            this.valid = valid;
            this.proxy = (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (p, method, args) -> {
                        switch (method.getName()) {
                            case "isClosed":
                                return closed;
                            case "isValid":
                                return valid && !closed;
                            case "close":
                                if (failOnClose) {
                                    throw new SQLException("the connection cannot be closed");
                                }
                                closed = true;
                                return null;
                            case "getAutoCommit":
                                return Boolean.TRUE;
                            case "setAutoCommit":
                                return null;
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

        /**
         * @return the connection
         */
        Connection connection() {
            return proxy;
        }
    }
}
