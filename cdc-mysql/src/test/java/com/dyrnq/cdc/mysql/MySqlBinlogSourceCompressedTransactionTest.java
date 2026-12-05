package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;

/**
 * The capture that meets a compressed transaction.
 *
 * <p>The rows of a compressed transaction are inside the event of the binlog and the capture
 * cannot decode them. The capture is blocked on that event: the connection is cut and the
 * transaction is read again when the source stops compressing its transactions. Nothing is
 * published, and the position does not move past the transaction.
 */
class MySqlBinlogSourceCompressedTransactionTest {

    /**
     * A schema cache that is never asked: the transaction is refused before its rows are decoded.
     */
    private static class UnusedCache extends TableSchemaCache {

        UnusedCache() {
            super("jdbc:mysql://127.0.0.1:1/demo", "cdc", "cdc");
        }

        @Override
        public TableSchema get(String db, String table) {
            throw new IllegalStateException("the schema of a compressed transaction must not be read");
        }
    }

    private static Event transactionPayload() {
        TransactionPayloadEventData data = new TransactionPayloadEventData();
        data.setPayloadSize(12);
        data.setUncompressedSize(64);
        data.setCompressionType(1);

        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(EventType.TRANSACTION_PAYLOAD);
        header.setTimestamp(1700000000000L);
        header.setServerId(10001L);
        header.setEventLength(20);
        header.setNextPosition(120);
        return new Event(header, data);
    }

    @Test
    @DisplayName("the capture is blocked on a compressed transaction")
    void theCaptureIsBlockedOnTheTransaction() {
        List<CdcRecord> published = new ArrayList<>();
        MySqlBinlogSource source =
                new MySqlBinlogSource(new MySqlSourceConfig(), new UnusedCache(), published::addAll, null);

        source.onEvent(transactionPayload());

        assertTrue(source.blocked(), "the capture must be blocked on the compressed transaction");
        assertTrue(published.isEmpty(), "the rows of the transaction must not be published");
    }
}
