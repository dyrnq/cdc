package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;

/**
 * The transactions that the source compresses.
 *
 * <p>The source that runs with {@code binlog_transaction_compression=ON} writes a whole transaction
 * as one event of the binlog (the type 40, {@code TRANSACTION_PAYLOAD}), and the rows of the
 * transaction are inside it.
 *
 * <p>Such a transaction used to be dropped: the router had no case for the event, it went on to
 * the next one and the position moved past it. The rows of the transaction were never published
 * and never read again. It is not consumed any more: the capture is blocked on it and reads the
 * transaction again (the position does not move past it).
 */
class BinlogEventRouterCompressedTransactionTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    /**
     * A schema cache that is never asked: the transaction is refused before its rows are decoded.
     */
    private static class UnusedCache extends TableSchemaCache {

        UnusedCache() {
            super("jdbc:mysql://127.0.0.1:1/" + DB, "cdc", "cdc");
        }

        @Override
        public TableSchema get(String db, String table) {
            throw new IllegalStateException("the schema of a compressed transaction must not be read");
        }
    }

    private static Event transactionPayload(long position) {
        TransactionPayloadEventData data = new TransactionPayloadEventData();
        data.setPayloadSize(12);
        data.setUncompressedSize(64);
        data.setCompressionType(1);
        return event(EventType.TRANSACTION_PAYLOAD, data, position);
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

    @Test
    @DisplayName("a compressed transaction is not consumed")
    void theCompressedTransactionIsNotConsumed() {
        TableMapRegistry tableMaps = new TableMapRegistry();
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new UnusedCache());

        List<CdcRecord> records = new ArrayList<>();
        CompressedTransactionException failure =
                assertThrows(CompressedTransactionException.class, () -> router.route(transactionPayload(100)));

        assertTrue(
                failure.getMessage().contains("binlog_transaction_compression"),
                "the reason has to tell what to change: " + failure.getMessage());
        assertTrue(records.isEmpty(), "the rows of the transaction must not be published");
    }

    @Test
    @DisplayName("the position does not move past a compressed transaction")
    void thePositionDoesNotMovePastTheTransaction() {
        TableMapRegistry tableMaps = new TableMapRegistry();
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new UnusedCache());

        // the transaction starts here
        QueryEventData begin = new QueryEventData();
        begin.setDatabase(DB);
        begin.setSql("BEGIN");
        router.route(event(EventType.QUERY, begin, 100));

        assertThrows(CompressedTransactionException.class, () -> router.route(transactionPayload(120)));

        assertEquals(120, router.lastPosition(), "the position must not move past the compressed transaction");
        BinlogOffset resume = router.resumeOffset();
        assertNotNull(resume, "the capture has to resume somewhere");
        assertEquals(100, resume.getPosition(), "the transaction is read again from its beginning");
    }
}
