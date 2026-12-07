package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.XAPrepareEventData;

/**
 * Replays {@link BinlogEventRouter} with <b>a real MySQL 8.0.46 binlog file that holds XA
 * transactions</b>.
 *
 * <p>The fixture {@code binlog/mysql-bin.xa.000010} was dumped straight out of the local MySQL,
 * its content is in this order (the positions are the ones of the file):
 *
 * <pre>
 * pos=157   ANONYMOUS_GTID   the transaction of the first INSERT starts here
 * pos=236   QUERY            BEGIN
 * pos=313   TABLE_MAP
 * pos=394   EXT_WRITE_ROWS   the row id=1 (A001)
 * pos=444   XID              → the row is published
 * pos=475   ANONYMOUS_GTID   the transaction of the second INSERT starts here
 * pos=554   QUERY            BEGIN
 * pos=631   TABLE_MAP
 * pos=712   EXT_WRITE_ROWS   the row id=2 (A003)
 * pos=762   XID              → the row is published
 * pos=793   ANONYMOUS_GTID   the transaction of the XA transaction starts here
 * pos=872   QUERY            XA START X'78696431',X'',1
 * pos=970   TABLE_MAP
 * pos=1051  EXT_WRITE_ROWS   the row id=3 (A004)
 * pos=1101  QUERY            XA END X'78696431',X'',1
 * pos=1197  XA_PREPARE       → nothing is published: the transaction is not committed
 * pos=1237  ANONYMOUS_GTID   the transaction of the XA COMMIT starts here
 * pos=1314  QUERY            XA COMMIT X'78696431',X'',1  → the row id=3 is published
 * pos=1413  ANONYMOUS_GTID   the transaction of the XA ROLLBACK starts here
 * pos=1492  QUERY            XA START X'78696432',X'',1
 * pos=1590  TABLE_MAP
 * pos=1671  EXT_WRITE_ROWS   the row id=4 (A005)
 * pos=1721  QUERY            XA END X'78696432',X'',1
 * pos=1817  XA_PREPARE       → nothing is published
 * pos=1857  ANONYMOUS_GTID   the transaction of the XA ROLLBACK starts here
 * pos=1934  QUERY            XA ROLLBACK X'78696432',X'',1 → the row id=4 is dropped
 * pos=2035  ANONYMOUS_GTID   the transaction of the last INSERT starts here
 * pos=2114  QUERY            BEGIN
 * pos=2191  TABLE_MAP
 * pos=2272  EXT_WRITE_ROWS   the row id=5 (A006)
 * pos=2322  XID              → the row is published
 * </pre>
 *
 * <p>The rows of the source are {@code 1, 2, 3, 5}: the row {@code 4} is the one of the XA
 * transaction that was rolled back, it must never reach the downstream.
 */
class BinlogEventRouterXaTest {

    /**
     * The database of the fixture.
     */
    private static final String DB = "cdc_xa";

    /**
     * The table of the fixture.
     */
    private static final String TABLE = "t_order";

    /**
     * The binlog file of the fixture.
     */
    private static final String FILE = "binlog/mysql-bin.xa.000010";

    /**
     * The name of the binlog file on the server.
     */
    private static final String BINLOG_FILENAME = "binlog.000010";

    /**
     * The table of the fixture: its columns must be the ones of the TABLE_MAP of the binlog.
     */
    private static final String TABLE_DDL = "CREATE TABLE " + TABLE + " ("
            + "id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT, "
            + "order_no VARCHAR(64) NOT NULL, "
            + "PRIMARY KEY(id)"
            + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

    /**
     * The index of the {@code XA_PREPARE} event of the first XA transaction: the connection
     * breaks there.
     */
    private static final int XA_PREPARE = 17;

    /**
     * The index of the {@code XA_COMMIT} statement of the first XA transaction.
     */
    private static final int XA_COMMIT = 19;

    /**
     * The position of the {@code ANONYMOUS_GTID} that opens the transaction of the first XA
     * transaction: it is the beginning of that transaction.
     */
    private static final long XA_TX_START = 793L;

    @BeforeAll
    static void setUp() {
        BinlogFixture.setUp(DB, TABLE, FILE, BINLOG_FILENAME, TABLE_DDL);
    }

    @AfterAll
    static void tearDown() {
        BinlogFixture.tearDown();
    }

    /**
     * Replays the fixture and collects the batch that every event produces.
     *
     * @return the batches
     * @throws Exception when the replay fails
     */
    private static List<List<CdcRecord>> replay() throws Exception {
        TableMapRegistry tableMaps = new TableMapRegistry();
        List<List<CdcRecord>> batches = new ArrayList<>();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);
            for (Event event : BinlogFixture.events(tableMaps)) {
                batches.add(router.route(event));
            }
            assertEquals(0, router.schemaMismatch(), "the schema guard should not drop any event");
        }
        return batches;
    }

    /**
     * Replays the fixture up to an event and returns the router.
     *
     * @param last the index of the last event that is replayed
     * @return the router
     * @throws Exception when the replay fails
     */
    private static BinlogEventRouter replayUpTo(int last) throws Exception {
        TableMapRegistry tableMaps = new TableMapRegistry();
        TableSchemaCache cache = new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD);
        BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);
        List<Event> events = BinlogFixture.events(tableMaps);
        for (int i = 0; i <= last; i++) {
            router.route(events.get(i));
        }
        return router;
    }

    /**
     * @param records the records
     * @return the identifiers of the rows they carry
     */
    private static List<Long> ids(List<CdcRecord> records) {
        List<Long> ids = new ArrayList<>();
        for (CdcRecord record : records) {
            ids.add(((Number) record.getRow().get("id")).longValue());
        }
        return ids;
    }

    @Test
    @DisplayName("real binlog replay: the rows of a rolled back XA transaction are not published")
    void theRowsOfARolledBackXaTransactionAreNotPublished() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<List<CdcRecord>> batches = replay();

        List<Long> published = new ArrayList<>();
        for (List<CdcRecord> batch : batches) {
            published.addAll(ids(batch));
        }

        assertEquals(
                Arrays.asList(1L, 2L, 3L, 5L),
                published,
                "the row of the rolled back XA transaction (id=4) must not be published: " + published);
    }

    @Test
    @DisplayName("real binlog replay: the rows of an XA transaction are published in a batch of their own")
    void theRowsOfAnXaTransactionArePublishedInABatchOfTheirOwn() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<List<CdcRecord>> batches = replay();

        List<List<Long>> published = new ArrayList<>();
        for (List<CdcRecord> batch : batches) {
            if (!batch.isEmpty()) {
                published.add(ids(batch));
            }
        }

        // Four transactions, four batches: the rows of the XA transaction are not mixed with
        // the rows of the transactions that come before or after it.
        assertEquals(4, published.size(), "unexpected number of batches: " + published);
        assertEquals(Arrays.asList(1L), published.get(0), "the first transaction");
        assertEquals(Arrays.asList(2L), published.get(1), "the second transaction");
        assertEquals(Arrays.asList(3L), published.get(2), "the XA transaction that was committed");
        assertEquals(Arrays.asList(5L), published.get(3), "the transaction that follows the XA transactions");
    }

    @Test
    @DisplayName("real binlog replay: the prepare of an XA transaction publishes nothing")
    void thePreparePublishesNothing() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        TableMapRegistry tableMaps = new TableMapRegistry();
        List<Event> events = BinlogFixture.events(tableMaps);
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);

            // the events up to the XA PREPARE
            for (int i = 0; i <= XA_PREPARE; i++) {
                List<CdcRecord> records = router.route(events.get(i));
                if (i > XA_PREPARE - 4) {
                    // the rows of the XA transaction are not published before the commit
                    assertTrue(records.isEmpty(), "the event " + i + " published " + records);
                }
            }

            // the commit publishes the row of the XA transaction
            List<CdcRecord> committed = router.route(events.get(XA_COMMIT));
            assertEquals(Arrays.asList(3L), ids(committed), "the commit of the XA transaction");
        }
    }

    @Test
    @DisplayName("real binlog replay: the resume position does not skip an XA transaction that is not committed")
    void theResumePositionDoesNotSkipAnUncommittedXaTransaction() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        BinlogEventRouter router = replayUpTo(XA_PREPARE);

        BinlogOffset resume = router.resumeOffset();
        assertEquals(BINLOG_FILENAME, resume.getFile());
        assertEquals(
                XA_TX_START,
                resume.getPosition(),
                "the XA transaction has to be read again from its beginning: its rows are in the binlog of a"
                        + " transaction that the server does not send again");
        assertTrue(resume.getPosition() < router.lastPosition(), "the resume position is the one of the transaction");
    }

    @Test
    @DisplayName("real binlog replay: the resume position is the last one when every XA transaction is committed")
    void theResumePositionIsTheLastOneWhenTheXaTransactionsAreCommitted() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        TableMapRegistry tableMaps = new TableMapRegistry();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);
            for (Event event : BinlogFixture.events(tableMaps)) {
                router.route(event);
            }

            BinlogOffset resume = router.resumeOffset();
            assertEquals(
                    router.lastPosition(),
                    resume.getPosition(),
                    "every XA transaction is committed: the capture goes on where it stopped");
        }
    }

    @Test
    @DisplayName("the GTID of the transaction that carries the prepare is not executed before the commit")
    void theGtidOfThePrepareIsNotExecutedBeforeTheCommit() throws Exception {
        String uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        TableMapRegistry tableMaps = new TableMapRegistry();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);

            // the transaction that carries the rows of the XA transaction
            router.route(gtid(uuid + ":1", 100));
            router.route(query("XA START X'78696431',X'',1", 200));
            router.route(xaPrepare("xid1", 300));

            assertFalse(
                    router.executedGtidSet().contains(uuid + ":1"),
                    "the transaction that carries the prepare is not committed yet: its rows have to be read"
                            + " again after a reconnect, so its GTID must not be executed: "
                            + router.executedGtidSet());

            // the transaction that carries the commit
            router.route(gtid(uuid + ":2", 400));
            router.route(query("XA COMMIT X'78696431',X'',1", 500));

            assertEquals(
                    uuid + ":1-2",
                    router.executedGtidSet(),
                    "the transaction is committed: its GTID and the GTID of the commit are executed");
        }
    }

    /**
     * Builds a GTID event.
     *
     * @param gtid     the GTID of the transaction
     * @param position the position of the event
     * @return the event
     */
    private static Event gtid(String gtid, long position) {
        GtidEventData data = new GtidEventData();
        data.setGtid(gtid);
        return event(EventType.GTID, data, position);
    }

    /**
     * Builds a query event.
     *
     * @param sql      the statement
     * @param position the position of the event
     * @return the event
     */
    private static Event query(String sql, long position) {
        QueryEventData data = new QueryEventData();
        data.setSql(sql);
        return event(EventType.QUERY, data, position);
    }

    /**
     * Builds an {@code XA PREPARE} event.
     *
     * @param xid      the identifier of the transaction
     * @param position the position of the event
     * @return the event
     */
    private static Event xaPrepare(String xid, long position) {
        byte[] gtrid = xid.getBytes(StandardCharsets.UTF_8);
        XAPrepareEventData data = new XAPrepareEventData();
        data.setFormatID(1);
        data.setGtridLength(gtrid.length);
        data.setBqualLength(0);
        data.setData(gtrid);
        return event(EventType.XA_PREPARE, data, position);
    }

    /**
     * Builds an event.
     *
     * @param type     the type of the event
     * @param data     the data of the event
     * @param position the position of the event
     * @return the event
     */
    private static Event event(EventType type, EventData data, long position) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(1_700_000_000_000L);
        // the position of an event is computed out of the length of the event and the position
        // of the next one
        header.setEventLength(10L);
        header.setNextPosition(position + 10L);
        return new Event(header, data);
    }
}
