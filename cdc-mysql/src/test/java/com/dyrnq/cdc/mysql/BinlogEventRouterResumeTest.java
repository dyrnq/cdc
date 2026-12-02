package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;

/**
 * The position a reconnect goes back to.
 *
 * <p>The fixture is a real binlog file, its events are in this order (the positions are the ones
 * of the file):
 * <pre>
 * #2  ANONYMOUS_GTID   pos=157    the transaction of the CREATE DATABASE starts here
 * #3  QUERY            pos=234    CREATE DATABASE (implicitly committed, no XID)
 * #4  ANONYMOUS_GTID   pos=351
 * #5  QUERY            pos=430    CREATE TABLE (implicitly committed, no XID)
 * #6  ANONYMOUS_GTID   pos=980    the transaction of the INSERT starts here
 * #7  QUERY            pos=1059   BEGIN
 * #8  TABLE_MAP        pos=1145
 * #9  EXT_WRITE_ROWS   pos=1228   the row of the transaction
 * #10 XID              pos=1333   the commit of the transaction
 * ...
 * #35 ROTATE           pos=3200   the rotation to the next file
 * </pre>
 */
class BinlogEventRouterResumeTest {

    /**
     * The index of the WRITE_ROWS of the first row transaction: the connection breaks there.
     */
    private static final int WRITE_ROWS = 9;

    /**
     * The position of the ANONYMOUS_GTID that opens the first row transaction.
     */
    private static final long TX_START = 980L;

    @BeforeAll
    static void setUp() {
        BinlogFixture.setUp();
    }

    @AfterAll
    static void tearDown() {
        BinlogFixture.tearDown();
    }

    @Test
    @DisplayName("the resume position is the beginning of the transaction that was being read")
    void resumesAtTheBeginningOfTheTransaction() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        TableMapRegistry tableMaps = new TableMapRegistry();
        List<Event> events = BinlogFixture.events(tableMaps);
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);

            // the events up to the row of the transaction (the connection breaks there)
            for (int i = 0; i <= WRITE_ROWS; i++) {
                router.route(events.get(i));
            }

            BinlogOffset resume = router.resumeOffset();
            assertEquals("binlog.000003", resume.getFile());
            assertEquals(
                    TX_START,
                    resume.getPosition(),
                    "the transaction has to be read again from its beginning, not from the middle");
            assertTrue(
                    resume.getPosition() < router.lastPosition(), "the resume position is the one of the transaction");
        }
    }

    @Test
    @DisplayName("the resume position is the position of the last event when no transaction is open")
    void resumesAtTheLastPosition() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        TableMapRegistry tableMaps = new TableMapRegistry();
        List<Event> events = BinlogFixture.events(tableMaps);
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);

            for (Event event : events) {
                router.route(event);
            }

            BinlogOffset resume = router.resumeOffset();
            assertEquals(
                    router.lastPosition(), resume.getPosition(), "the resume position is the one of the last event");
            assertEquals(router.binlogFile(), resume.getFile(), "the resume position is in the current file");
        }
    }

    @Test
    @DisplayName("the interrupted transaction is read again as a whole: no duplicate, nothing lost")
    void interruptedTransactionIsReadAgain() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        TableMapRegistry tableMaps = new TableMapRegistry();
        List<Event> events = BinlogFixture.events(tableMaps);
        List<CdcRecord> records = new ArrayList<>();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);

            // the connection breaks in the middle of the first row transaction
            for (int i = 0; i <= WRITE_ROWS; i++) {
                records.addAll(router.route(events.get(i)));
            }
            router.resetTransaction();

            // the reconnect: the server sends the events from the resume position again
            BinlogOffset resume = router.resumeOffset();
            for (Event event : events) {
                if (positionOf(event) >= resume.getPosition()) {
                    records.addAll(router.route(event));
                }
            }

            // the same records as the replay without any interruption: the transaction is read
            // again, but it is not published twice
            assertEquals(9, records.size(), "unexpected record count");
        }
    }

    @Test
    @DisplayName("without the reset the interrupted transaction is published twice")
    void interruptedTransactionWouldBePublishedTwice() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        TableMapRegistry tableMaps = new TableMapRegistry();
        List<Event> events = BinlogFixture.events(tableMaps);
        List<CdcRecord> records = new ArrayList<>();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);

            for (int i = 0; i <= WRITE_ROWS; i++) {
                records.addAll(router.route(events.get(i)));
            }
            // no reset: the records that are still buffered are flushed by the BEGIN of the
            // transaction that is read again

            BinlogOffset resume = router.resumeOffset();
            for (Event event : events) {
                if (positionOf(event) >= resume.getPosition()) {
                    records.addAll(router.route(event));
                }
            }

            assertEquals(10, records.size(), "the row of the interrupted transaction is published twice");
        }
    }

    @Test
    @DisplayName("the resume position of a capture that read nothing is empty")
    void nothingWasRead() throws Exception {
        TableMapRegistry tableMaps = new TableMapRegistry();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);
            assertNull(router.resumeOffset(), "there is nothing to resume from");
        }
    }

    @Test
    @DisplayName("the executed GTID set starts with the configured one")
    void theConfiguredSetIsExecuted() {
        MySqlSourceConfig config = BinlogFixture.config();
        config.setGtidSet("uuid:1-10");

        TableMapRegistry tableMaps = new TableMapRegistry();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(config, tableMaps, cache);
            assertEquals(
                    "uuid:1-10",
                    router.executedGtidSet(),
                    "the GTIDs of the start set are executed: a reconnect must not ask for them again");
        }
    }

    /**
     * @param event the event
     * @return the position of the event in the binlog file
     */
    private static long positionOf(Event event) {
        return ((EventHeaderV4) event.getHeader()).getPosition();
    }

    @Test
    @DisplayName("the events of the fixture are the ones the test assumes")
    void fixtureLayout() throws Exception {
        TableMapRegistry tableMaps = new TableMapRegistry();
        List<Event> events = BinlogFixture.events(tableMaps);
        assertEquals(1228L, positionOf(events.get(WRITE_ROWS)), "the position of the WRITE_ROWS");
        assertEquals(
                TX_START,
                positionOf(events.get(WRITE_ROWS - 3)),
                "the position of the ANONYMOUS_GTID of the transaction");
    }
}
