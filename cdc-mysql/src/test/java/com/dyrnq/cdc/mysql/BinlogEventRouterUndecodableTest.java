package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;

/**
 * The rows whose TABLE_MAP is missing.
 *
 * <p>The TABLE_MAP event carries the columns of the rows that follow it. When it is missing (the
 * capture joined the stream in the middle of a transaction, or the event was lost), the rows
 * cannot be decoded at all: their number of columns is unknown.
 *
 * <p>Such a row used to be dropped: the capture went on, and the offset moved past it - the data
 * was gone, without a trace. It is not consumed any more: the capture is blocked on it and reads
 * the transaction again (the position does not move past the row).
 */
class BinlogEventRouterUndecodableTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    private static final long TABLE_ID = 4711L;

    /**
     * A schema cache that is never asked: the rows are blocked before their schema is resolved.
     */
    private static class UnusedCache extends TableSchemaCache {

        UnusedCache() {
            super("jdbc:mysql://127.0.0.1:1/" + DB, "cdc", "cdc");
        }

        @Override
        public TableSchema get(String db, String table) {
            throw new IllegalStateException("the schema of a row without a TABLE_MAP must not be read");
        }
    }

    private static Event writeRows(long tableId) {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(tableId);
        data.setRows(java.util.Collections.singletonList(new Serializable[] {1L, "A001"}));
        return event(EventType.EXT_WRITE_ROWS, data, 140);
    }

    private static Event updateRows(long tableId) {
        UpdateRowsEventData data = new UpdateRowsEventData();
        data.setTableId(tableId);
        Serializable[] before = new Serializable[] {1L, "A001"};
        Serializable[] after = new Serializable[] {1L, "A002"};
        data.setRows(java.util.Collections.singletonList(new java.util.AbstractMap.SimpleEntry<>(before, after)));
        return event(EventType.EXT_UPDATE_ROWS, data, 140);
    }

    private static Event deleteRows(long tableId) {
        DeleteRowsEventData data = new DeleteRowsEventData();
        data.setTableId(tableId);
        data.setRows(java.util.Collections.singletonList(new Serializable[] {1L, "A001"}));
        return event(EventType.EXT_DELETE_ROWS, data, 140);
    }

    private static Event event(EventType type, com.github.shyiko.mysql.binlog.event.EventData data, long position) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(1700000000000L);
        header.setServerId(10001L);
        // the position of an event is the position that follows it minus its length
        header.setEventLength(20);
        header.setNextPosition(position + 20);
        return new Event(header, data);
    }

    /**
     * Routes the event with a router that does not know the TABLE_MAP of the table.
     *
     * @param event the event
     * @return the router and the records it published
     */
    private static Run route(Event event) {
        TableMapRegistry tableMaps = new TableMapRegistry();
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new UnusedCache());

        List<CdcRecord> records = new ArrayList<>();
        UndecodableRowException failure = null;
        try {
            records.addAll(router.route(event));
        } catch (UndecodableRowException e) {
            failure = e;
        }
        return new Run(router, records, failure);
    }

    /**
     * The result of a replay: the router (its counters) and the records it published.
     */
    private static final class Run {

        private final BinlogEventRouter router;

        private final List<CdcRecord> records;

        private final UndecodableRowException failure;

        Run(BinlogEventRouter router, List<CdcRecord> records, UndecodableRowException failure) {
            this.router = router;
            this.records = records;
            this.failure = failure;
        }
    }

    @Test
    @DisplayName("a write without the TABLE_MAP of its table is not consumed")
    void theWriteWithoutTheTableMapIsNotConsumed() {
        Run run = route(writeRows(TABLE_ID));

        assertNotNull(run.failure, "the capture must be blocked on the row");
        assertTrue(run.failure.getMessage().contains("TABLE_MAP"), run.failure.getMessage());
        assertTrue(run.records.isEmpty(), "the row must not be published");
        assertEquals(1, run.router.blockedRows(), "the blocked row has to be counted");
    }

    @Test
    @DisplayName("an update without the TABLE_MAP of its table is not consumed")
    void theUpdateWithoutTheTableMapIsNotConsumed() {
        Run run = route(updateRows(TABLE_ID));

        assertNotNull(run.failure, "the capture must be blocked on the row");
        assertTrue(run.failure.getMessage().contains("TABLE_MAP"), run.failure.getMessage());
        assertTrue(run.records.isEmpty(), "the row must not be published");
        assertEquals(1, run.router.blockedRows(), "the blocked row has to be counted");
    }

    @Test
    @DisplayName("a delete without the TABLE_MAP of its table is not consumed")
    void theDeleteWithoutTheTableMapIsNotConsumed() {
        Run run = route(deleteRows(TABLE_ID));

        assertNotNull(run.failure, "the capture must be blocked on the row");
        assertTrue(run.failure.getMessage().contains("TABLE_MAP"), run.failure.getMessage());
        assertTrue(run.records.isEmpty(), "the row must not be published");
        assertEquals(1, run.router.blockedRows(), "the blocked row has to be counted");
    }

    @Test
    @DisplayName("the position does not move past the row whose TABLE_MAP is missing")
    void thePositionDoesNotMovePastTheRow() {
        TableMapRegistry tableMaps = new TableMapRegistry();
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new UnusedCache());

        // the transaction starts here
        QueryEventData begin = new QueryEventData();
        begin.setDatabase(DB);
        begin.setSql("BEGIN");
        router.route(event(EventType.QUERY, begin, 100));

        assertThrows(UndecodableRowException.class, () -> router.route(writeRows(TABLE_ID)));

        assertEquals(120, router.lastPosition(), "the position must not move past the row that cannot be decoded");
        BinlogOffset resume = router.resumeOffset();
        assertNotNull(resume, "the capture has to resume somewhere");
        assertEquals(100, resume.getPosition(), "the transaction is read again from its beginning");
    }
}
