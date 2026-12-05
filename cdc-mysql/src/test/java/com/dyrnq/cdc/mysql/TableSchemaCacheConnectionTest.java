package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Deque;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The connection of the schema cache is not leaked.
 *
 * <p>When the connection to the source breaks (the database restarts, the network hiccups), a
 * new one is opened. The broken one still holds a socket (a file descriptor), so it has to be
 * closed: dropping it without closing it leaks one on every break, and the process runs out of
 * them after a while.
 */
class TableSchemaCacheConnectionTest {

    @Test
    @DisplayName("a broken connection is closed when it is replaced")
    void aBrokenConnectionIsClosedWhenItIsReplaced() throws Exception {
        FakeConnection broken = new FakeConnection(false);
        FakeConnection fresh = new FakeConnection(true);
        TestCache cache = new TestCache(broken, fresh);

        assertSame(broken.connection(), cache.connection(), "the first connection was not opened");
        assertSame(fresh.connection(), cache.connection(), "the broken connection was not replaced");
        assertTrue(broken.closed, "the broken connection was not closed");
        assertFalse(fresh.closed, "the connection that is used was closed");
    }

    @Test
    @DisplayName("a connection that cannot be closed does not stop the new one from being opened")
    void aConnectionThatCannotBeClosedDoesNotStopTheNewOneFromBeingOpened() throws Exception {
        FakeConnection broken = new FakeConnection(false);
        broken.failOnClose = true;
        FakeConnection fresh = new FakeConnection(true);
        TestCache cache = new TestCache(broken, fresh);

        assertSame(broken.connection(), cache.connection(), "the first connection was not opened");
        assertSame(fresh.connection(), cache.connection(), "the broken connection was not replaced");
        assertFalse(broken.closed, "the connection that could not be closed was closed");
    }

    @Test
    @DisplayName("a connection that works is neither replaced nor closed")
    void aConnectionThatWorksIsNeitherReplacedNorClosed() throws Exception {
        FakeConnection working = new FakeConnection(true);
        TestCache cache = new TestCache(working);

        assertSame(working.connection(), cache.connection());
        assertSame(working.connection(), cache.connection());
        assertFalse(working.closed, "the connection that is used was closed");
    }

    /**
     * The cache of the tests: it does not talk to a source, the connections are the fake ones of
     * the test.
     */
    private static class TestCache extends TableSchemaCache {

        private final Deque<FakeConnection> queue = new ArrayDeque<>();

        TestCache(FakeConnection... connections) {
            super("jdbc:mysql://127.0.0.1:3306/", "root", "root");
            for (FakeConnection connection : connections) {
                queue.add(connection);
            }
        }

        @Override
        Connection open() {
            FakeConnection conn = queue.poll();
            if (conn == null) {
                throw new IllegalStateException("the test did not prepare a connection");
            }
            return conn.connection();
        }
    }

    /**
     * A connection that answers what the cache asks it, and that remembers whether it was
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
