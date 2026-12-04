package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

/**
 * The events of the binlog that cannot be read.
 *
 * <p>The connector reads the events of the binlog one by one. When it cannot read one of them, it
 * says so and goes on to the next one: the rows of that event are lost, and the commit of the
 * transaction that follows publishes the transaction without them - and moves the position past
 * them. The capture does not let that happen: it is blocked, the connection is cut, and the
 * transaction is read again from its beginning.
 *
 * <p>The fixture is a real binlog file, the transaction that is used here is the one of the two
 * inserts:
 * <pre>
 * #16 ANONYMOUS_GTID   pos=1820   the transaction starts here
 * #17 QUERY            pos=1899   BEGIN
 * #18 TABLE_MAP        pos=1977
 * #19 EXT_WRITE_ROWS   pos=2060   the insert of A002
 * #20 TABLE_MAP        pos=2126
 * #21 EXT_WRITE_ROWS   pos=2209   the insert of A003 (this one cannot be read)
 * #22 XID              pos=2275   the commit of the transaction
 * </pre>
 */
class MySqlBinlogSourceFailureTest {

    /**
     * The index of the ANONYMOUS_GTID that opens the transaction.
     */
    private static final int TX_START = 16;

    /**
     * The index of the first row of the transaction.
     */
    private static final int FIRST_ROW = 19;

    /**
     * The index of the second row of the transaction: this is the event that cannot be read.
     */
    private static final int SECOND_ROW = 21;

    /**
     * The index of the XID that commits the transaction.
     */
    private static final int COMMIT = 22;

    /**
     * The position of the ANONYMOUS_GTID that opens the transaction.
     */
    private static final long TX_START_POSITION = 1820L;

    /**
     * The position of the event that cannot be read.
     */
    private static final long FAILED_EVENT_POSITION = 2209L;

    @BeforeAll
    static void setUp() {
        BinlogFixture.setUp();
    }

    @AfterAll
    static void tearDown() {
        BinlogFixture.tearDown();
    }

    @Test
    @DisplayName("the transaction of an event that cannot be read is not published")
    void theTransactionIsNotPublished() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<CdcRecord> published = new ArrayList<>();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            MySqlBinlogSource source = new MySqlBinlogSource(BinlogFixture.config(), cache, published::addAll, null);
            List<Event> events = BinlogFixture.events(source.tableMaps());

            // the connector reads the transaction up to its first row
            for (int i = TX_START; i <= FIRST_ROW; i++) {
                source.onEvent(events.get(i));
            }

            // the second row cannot be read: the connector says so and goes on to the next event
            source.onEventDeserializationFailure(unreadableEvent(BinlogFixture.bytes(), events.get(SECOND_ROW)));

            // the connector goes on to the commit of the transaction: it must not publish the
            // transaction without the row that could not be read
            source.onEvent(events.get(COMMIT));

            assertTrue(
                    published.isEmpty(),
                    "the transaction of the event that cannot be read must not be published: " + published.size()
                            + " records");
            assertTrue(source.blocked(), "the capture must be blocked on the event that cannot be read");
        }
    }

    @Test
    @DisplayName("the position does not move past the event that cannot be read")
    void thePositionDoesNotMovePastTheFailedEvent() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            MySqlBinlogSource source = new MySqlBinlogSource(BinlogFixture.config(), cache, records -> {}, null);
            List<Event> events = BinlogFixture.events(source.tableMaps());

            for (int i = TX_START; i <= FIRST_ROW; i++) {
                source.onEvent(events.get(i));
            }

            source.onEventDeserializationFailure(unreadableEvent(BinlogFixture.bytes(), events.get(SECOND_ROW)));
            source.onEvent(events.get(COMMIT));

            BinlogOffset resume = source.resumeOffset();
            assertNotNull(resume, "the capture has to resume somewhere");
            assertEquals(
                    TX_START_POSITION,
                    resume.getPosition(),
                    "the transaction has to be read again from its beginning, not from the middle");
            assertTrue(
                    resume.getPosition() < FAILED_EVENT_POSITION,
                    "the position must not move past the event that cannot be read");
        }
    }

    @Test
    @DisplayName("the transaction is published as a whole after the reconnect")
    void theTransactionIsPublishedAfterTheReconnect() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<CdcRecord> published = new ArrayList<>();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            MySqlBinlogSource source = new MySqlBinlogSource(BinlogFixture.config(), cache, published::addAll, null);
            List<Event> events = BinlogFixture.events(source.tableMaps());

            for (int i = TX_START; i <= FIRST_ROW; i++) {
                source.onEvent(events.get(i));
            }
            source.onEventDeserializationFailure(unreadableEvent(BinlogFixture.bytes(), events.get(SECOND_ROW)));
            source.onEvent(events.get(COMMIT));

            // the reconnect: the capture goes back to the beginning of the transaction and reads
            // it again
            BinlogOffset resume = source.prepareTheReconnect();
            assertNotNull(resume, "the capture has to resume somewhere");
            source.connectionEstablished();
            for (Event event : events) {
                if (positionOf(event) >= resume.getPosition()) {
                    source.onEvent(event);
                }
            }

            // the two rows of the transaction are published, none of them twice
            List<String> orders = published.stream()
                    .filter(record -> record.getOp() == OpType.INSERT)
                    .map(record -> String.valueOf(record.getRow().get("order_no")))
                    .toList();
            assertTrue(orders.contains("A002"), "the first row of the transaction is missing: " + orders);
            assertTrue(orders.contains("A003"), "the row that could not be read is missing: " + orders);
            assertEquals(
                    1,
                    orders.stream().filter("A002"::equals).count(),
                    "the first row of the transaction must not be published twice: " + orders);
            assertEquals(
                    1,
                    orders.stream().filter("A003"::equals).count(),
                    "the row that could not be read must not be published twice: " + orders);
        }
    }

    /**
     * Reads an event the way the connector does, but without the TABLE_MAP of its table.
     *
     * <p>This is the failure the connector reports when the capture joins the stream in the middle
     * of a transaction: the TABLE_MAP of the table is not known, so the rows cannot be decoded.
     *
     * @param bytes the bytes of the binlog file
     * @param event the event that cannot be read
     * @return the failure the connector reports
     */
    private static Exception unreadableEvent(byte[] bytes, Event event) {
        EventHeaderV4 header = (EventHeaderV4) event.getHeader();
        int from = (int) header.getPosition();
        int to = from + (int) header.getEventLength();
        // a deserializer that does not know the TABLE_MAP of the table
        EventDeserializer deserializer = EventDeserializerFactory.create(new HashMap<>());
        try {
            deserializer.nextEvent(new ByteArrayInputStream(Arrays.copyOfRange(bytes, from, to)));
        } catch (Exception e) {
            return e;
        }
        throw new AssertionError("the event should not be readable without its TABLE_MAP");
    }

    /**
     * @param event the event
     * @return the position of the event in the binlog file
     */
    private static long positionOf(Event event) {
        return ((EventHeaderV4) event.getHeader()).getPosition();
    }
}
