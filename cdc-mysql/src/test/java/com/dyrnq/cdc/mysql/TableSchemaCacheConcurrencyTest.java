package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The connection of the metadata is not used by two threads at the same time.
 *
 * <p>The cache of the schema is read by two threads: the thread of the binlog and the thread of
 * the management endpoints. A JDBC connection is not thread safe: two threads that drive the same
 * connection at the same time mix their statements up (the result of one of them is read as the
 * result of the other one), and the driver may refuse the connection.
 *
 * <p>The test drives the connection with a fake one that remembers whether two threads were
 * inside it at the same time. The fake waits for the other thread at the first query, so the two
 * threads are inside the connection at the same time when nothing keeps them apart.
 */
class TableSchemaCacheConcurrencyTest {

    @Test
    @DisplayName("two threads do not use the connection of the metadata at the same time")
    void twoThreadsDoNotUseTheConnectionAtTheSameTime() throws Exception {
        FakeConnection fake = new FakeConnection();
        TestCache cache = new TestCache(fake);

        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread binlog = reader(cache, "t_order", start, failure);
        Thread management = reader(cache, "t_customer", start, failure);

        start.countDown();
        binlog.join(30000L);
        management.join(30000L);

        assertNull(failure.get(), "the schema of a table could not be read: " + failure.get());
        assertFalse(
                fake.concurrentUse(),
                "the connection of the metadata was used by two threads at the same time: the statements of"
                        + " the two of them are mixed up");
    }

    /**
     * Reads the schema of a table in a thread of its own.
     *
     * @param cache   the cache to read
     * @param table   the table to read
     * @param start   the latch that releases the thread
     * @param failure the failure of the thread
     * @return the thread
     */
    private static Thread reader(
            TableSchemaCache cache, String table, CountDownLatch start, AtomicReference<Throwable> failure) {
        Thread thread = new Thread(() -> {
            try {
                start.await(30, TimeUnit.SECONDS);
                cache.get("demo", table);
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    /**
     * The cache of the tests: it does not talk to a source, the connection is the fake one of the
     * test.
     */
    private static final class TestCache extends TableSchemaCache {

        private final FakeConnection fake;

        TestCache(FakeConnection fake) {
            super("jdbc:mysql://127.0.0.1:3306/", "root", "root");
            this.fake = fake;
        }

        @Override
        Connection open() {
            return fake.connection();
        }
    }

    /**
     * A connection that answers what the cache asks it, and that remembers whether two threads
     * were inside it at the same time.
     */
    private static final class FakeConnection {

        /**
         * The number of threads that are inside the connection at this moment.
         */
        private final AtomicInteger inside = new AtomicInteger();

        /**
         * Whether two threads were inside the connection at the same time.
         */
        private final AtomicBoolean concurrent = new AtomicBoolean();

        /**
         * The barrier the first query waits at: the other thread has to come to the connection
         * too, otherwise the query is answered alone.
         */
        private final CyclicBarrier barrier = new CyclicBarrier(2);

        /**
         * Whether the first query was made.
         */
        private final AtomicBoolean first = new AtomicBoolean(true);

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
                        case "getMetaData":
                            return metadata();
                        case "prepareStatement":
                            return statement();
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
         * @return whether two threads were inside the connection at the same time
         */
        boolean concurrentUse() {
            return concurrent.get();
        }

        /**
         * The metadata of the fake connection: it holds no column, so the cache finds no table.
         *
         * @return the metadata
         */
        private DatabaseMetaData metadata() {
            return (DatabaseMetaData) Proxy.newProxyInstance(
                    DatabaseMetaData.class.getClassLoader(),
                    new Class<?>[] {DatabaseMetaData.class},
                    (p, method, args) -> {
                        switch (method.getName()) {
                            case "getColumns":
                            case "getPrimaryKeys":
                                return resultSet();
                            case "toString":
                                return "the fake metadata";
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
         * The statement of the fake connection: it holds no row.
         *
         * @return the statement
         */
        private PreparedStatement statement() {
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[] {PreparedStatement.class},
                    (p, method, args) -> {
                        switch (method.getName()) {
                            case "executeQuery":
                                return resultSet();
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

        /**
         * A result set that holds no row.
         *
         * <p>The first row that is asked for waits for the other thread: the two threads are
         * inside the connection at the same time when nothing keeps them apart.
         *
         * @return the result set
         */
        private ResultSet resultSet() {
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(), new Class<?>[] {ResultSet.class}, (p, method, args) -> {
                        switch (method.getName()) {
                            case "next":
                                return next();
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
         * Answers that the result set holds no row.
         *
         * @return {@code false}, there is no row
         */
        private Object next() {
            int threads = inside.incrementAndGet();
            try {
                if (threads > 1) {
                    // two threads are inside the connection: their statements are mixed up
                    concurrent.set(true);
                }
                if (first.compareAndSet(true, false)) {
                    try {
                        // the other thread has to come to the connection too: the wait ends when
                        // it comes, and when it does not come (because it waits for the lock of
                        // the cache) when the time is up
                        barrier.await(1, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        // the other thread is not there: it waits for the lock of the cache
                    }
                }
                return false;
            } finally {
                inside.decrementAndGet();
            }
        }
    }
}
