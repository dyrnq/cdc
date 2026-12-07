package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.GtidTaggedEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;

/**
 * The tagged transactions of MySQL 8.4.
 *
 * <p>A transaction that is tagged with {@code SET GTID_NEXT='AUTOMATIC:tag'} does not have a GTID
 * event in the binlog: MySQL 8.4 writes a <b>GTID_TAGGED</b> event instead. The event is the
 * beginning of the transaction, exactly like the GTID event is, so the router has to handle it the
 * same way: the GTID of the transaction is the current one, and it enters the set of the executed
 * GTIDs when the transaction is committed (otherwise the server sends it again after a reconnect
 * or an HA takeover, and the rows of the transaction are delivered twice).
 *
 * <p>The tag is part of the GTID ({@code uuid:tag:42}) and every tag has its own sequence
 * numbers: the set of the executed GTIDs has to keep it, otherwise the transaction 42 of a tag
 * would be taken for the transaction 42 without a tag.
 */
class BinlogEventRouterGtidTaggedTest {

    /**
     * The uuid of the server of the tests.
     */
    private static final String UUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

    /**
     * The tag of the transactions of the tests.
     */
    private static final String TAG = "mytag";

    @BeforeAll
    static void setUp() {
        BinlogFixture.setUp();
    }

    @AfterAll
    static void tearDown() {
        BinlogFixture.tearDown();
    }

    /**
     * Builds a router that does not need the local MySQL (no row is decoded).
     *
     * @return the router
     * @throws Exception when the router cannot be built
     */
    private static BinlogEventRouter router() throws Exception {
        TableSchemaCache cache = new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD);
        return new BinlogEventRouter(BinlogFixture.config(), new TableMapRegistry(), cache);
    }

    @Test
    @DisplayName("the GTID of a tagged transaction is the current one")
    void theGtidOfATaggedTransactionIsTheCurrentOne() throws Exception {
        BinlogEventRouter router = router();

        router.route(tagged(UUID + ":" + TAG + ":7", 100));

        assertEquals(
                UUID + ":" + TAG + ":7",
                router.currentGtid(),
                "the GTID of the tagged transaction is the current one: the records of the transaction carry it");
    }

    @Test
    @DisplayName("the GTID of a tagged transaction is executed when the transaction is committed")
    void theGtidOfATaggedTransactionIsExecutedWhenItIsCommitted() throws Exception {
        BinlogEventRouter router = router();

        router.route(tagged(UUID + ":" + TAG + ":7", 100));
        router.route(query("BEGIN", 200));
        router.route(xid(300));

        assertEquals(
                UUID + ":" + TAG + ":7",
                router.executedGtidSet(),
                "the transaction is committed: its GTID is executed, so that the server does not send it again");
    }

    @Test
    @DisplayName("the tag of the GTID is kept in the set of the executed GTIDs")
    void theTagOfTheGtidIsKept() throws Exception {
        BinlogEventRouter router = router();

        router.route(tagged(UUID + ":" + TAG + ":7", 100));
        router.route(query("BEGIN", 200));
        router.route(xid(300));

        assertEquals(
                UUID + ":" + TAG + ":7",
                router.executedGtidSet(),
                "every tag has its own sequence numbers: the transaction 7 of a tag is not the transaction 7"
                        + " without a tag");

        // The set that the capture asks the server for is the set that was executed, read again:
        // the tagged transaction has to be in it, otherwise the server sends it again.
        GtidSet set = new GtidSet();
        set.add(router.executedGtidSet());
        assertEquals(
                UUID + ":" + TAG + ":7",
                set.toSetString(),
                "the tagged transaction is not in the set of the executed ones: the server sends it again");
    }

    @Test
    @DisplayName("the GTID of a tagged transaction is executed even when it has no tag in the event")
    void theGtidOfATaggedTransactionWithoutATagIsExecuted() throws Exception {
        BinlogEventRouter router = router();

        router.route(tagged(UUID + ":7", 100));
        router.route(query("BEGIN", 200));
        router.route(xid(300));

        assertEquals(UUID + ":7", router.executedGtidSet(), "the transaction is committed: its GTID is executed");
    }

    @Test
    @DisplayName("the ordinary GTIDs and the tagged ones are in the same set")
    void theOrdinaryAndTheTaggedGtidsAreInTheSameSet() throws Exception {
        BinlogEventRouter router = router();

        for (int i = 1; i <= 5; i++) {
            router.route(gtid(UUID + ":" + i, 100L * i));
            router.route(query("BEGIN", 100L * i + 10));
            router.route(xid(100L * i + 20));
        }
        router.route(tagged(UUID + ":" + TAG + ":7", 600));
        router.route(query("BEGIN", 610));
        router.route(xid(620));

        assertEquals(
                UUID + ":1-5:" + TAG + ":7",
                router.executedGtidSet(),
                "the set of the executed GTIDs holds every transaction of the server");
    }

    @Test
    @DisplayName("the GTID of a tagged DDL is executed")
    void theGtidOfATaggedDdlIsExecuted() throws Exception {
        BinlogEventRouter router = router();

        router.route(tagged(UUID + ":" + TAG + ":8", 100));
        List<CdcRecord> records = router.route(query("CREATE TABLE demo.t_x (id INT)", 200));

        assertEquals(1, records.size(), "the DDL is published: " + records);
        assertEquals(OpType.DDL, records.get(0).getOp());
        assertEquals(
                UUID + ":" + TAG + ":8",
                records.get(0).getGtid(),
                "the record of the DDL carries the GTID of the tagged transaction");
        assertEquals(
                UUID + ":" + TAG + ":8",
                router.executedGtidSet(),
                "a DDL is committed by itself: its GTID is executed, so that the server does not send it again");
    }

    @Test
    @DisplayName("real binlog replay: the rows of a tagged transaction carry the tagged GTID")
    void theRowsOfATaggedTransactionCarryTheTaggedGtid() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        TableMapRegistry tableMaps = new TableMapRegistry();
        List<Event> events = taggedEvents(tableMaps);
        List<CdcRecord> records = new ArrayList<>();
        BinlogEventRouter router;
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            router = new BinlogEventRouter(BinlogFixture.config(), tableMaps, cache);
            for (Event event : events) {
                records.addAll(router.route(event));
            }
            assertEquals(0, router.schemaMismatch(), "the schema guard should not drop any event");
        }

        CdcRecord insert = null;
        for (CdcRecord record : records) {
            if (record.getOp() == OpType.INSERT) {
                insert = record;
            }
        }
        assertTrue(insert != null, "the row of the fixture is published: " + records);
        assertTrue(
                insert.getGtid().startsWith(UUID + ":" + TAG + ":"),
                "the row carries the GTID of the tagged transaction it belongs to: " + insert.getGtid());

        int transactions = 0;
        for (Event event : events) {
            if (((EventHeaderV4) event.getHeader()).getEventType() == EventType.GTID_TAGGED) {
                transactions++;
            }
        }
        assertEquals(
                UUID + ":" + TAG + ":1-" + transactions,
                router.executedGtidSet(),
                "every transaction of the fixture is tagged: their GTIDs are executed");
    }

    /**
     * Replays the fixture with the anonymous GTID of every transaction replaced by a tagged one.
     *
     * <p>MySQL 8.4 writes a GTID_TAGGED event instead of the GTID event of a tagged transaction:
     * the fixture of the tests is a MySQL 8.0 one (it holds anonymous GTIDs), so the events are
     * replaced to replay the same transactions as tagged ones.
     *
     * @param tableMaps the registry of the TABLE_MAP events
     * @return the events
     * @throws Exception when the fixture cannot be read
     */
    private static List<Event> taggedEvents(TableMapRegistry tableMaps) throws Exception {
        List<Event> events = BinlogFixture.events(tableMaps);
        List<Event> out = new ArrayList<>();
        int transaction = 0;
        for (Event event : events) {
            EventHeaderV4 header = (EventHeaderV4) event.getHeader();
            if (header.getEventType() == EventType.ANONYMOUS_GTID) {
                transaction++;
                out.add(tagged(UUID + ":" + TAG + ":" + transaction, header));
            } else {
                out.add(event);
            }
        }
        return out;
    }

    /**
     * Builds a tagged GTID event.
     *
     * @param gtid   the GTID of the transaction
     * @param source the header of the event that is replaced
     * @return the event
     */
    private static Event tagged(String gtid, EventHeaderV4 source) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(EventType.GTID_TAGGED);
        header.setTimestamp(source.getTimestamp());
        header.setServerId(source.getServerId());
        header.setEventLength(source.getEventLength());
        header.setNextPosition(source.getNextPosition());
        GtidTaggedEventData data = new GtidTaggedEventData();
        data.setGtid(gtid);
        return new Event(header, data);
    }

    /**
     * Builds a tagged GTID event.
     *
     * @param gtid     the GTID of the transaction
     * @param position the position of the event
     * @return the event
     */
    private static Event tagged(String gtid, long position) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(EventType.GTID_TAGGED);
        header.setTimestamp(1_700_000_000_000L);
        header.setEventLength(10L);
        header.setNextPosition(position + 10L);
        GtidTaggedEventData data = new GtidTaggedEventData();
        data.setGtid(gtid);
        return new Event(header, data);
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
        data.setDatabase("demo");
        return event(EventType.QUERY, data, position);
    }

    /**
     * Builds the commit of a transaction.
     *
     * @param position the position of the event
     * @return the event
     */
    private static Event xid(long position) {
        XidEventData data = new XidEventData();
        data.setXid(position);
        return event(EventType.XID, data, position);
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
