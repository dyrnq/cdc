package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;

/**
 * Replays <b>a real binlog file of a server that compresses its transactions</b>.
 *
 * <p>The fixture {@code binlog/mysql-bin.compressed.000001} was dumped straight out of a MySQL
 * 8.4.13 that runs with {@code binlog_transaction_compression=ON}. Its content is in this order:
 * <pre>
 * FORMAT_DESCRIPTION | PREVIOUS_GTIDS | the DDL of the table (its own transactions) |
 * TRANSACTION_PAYLOAD   ← the insert of the table, compressed into one event
 * </pre>
 *
 * <p>The point of this test is the TRANSACTION_PAYLOAD: the connector decodes the event and hands
 * the events of the transaction over, but nobody used them: the router had no case for the event,
 * it went on to the next one and the position moved past it. The whole transaction was dropped
 * without a trace.
 */
class CompressedTransactionFixtureTest {

    private static final String FILE = "binlog/mysql-bin.compressed.000001";

    private static final String DB = "dtest42";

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

    /**
     * Reads the events of the fixture file.
     *
     * @return the list of events
     * @throws IOException when the file cannot be read
     */
    private static List<Event> events() throws IOException {
        byte[] bytes;
        try (InputStream in =
                CompressedTransactionFixtureTest.class.getClassLoader().getResourceAsStream(FILE)) {
            if (in == null) {
                throw new IOException("fixture not found: " + FILE);
            }
            bytes = in.readAllBytes();
        }
        var deserializer = EventDeserializerFactory.create(new TableMapRegistry().raw());
        // the first 4 bytes are the header of the binlog file
        var stream =
                new com.github.shyiko.mysql.binlog.io.ByteArrayInputStream(Arrays.copyOfRange(bytes, 4, bytes.length));
        List<Event> out = new ArrayList<>();
        while (true) {
            Event event = deserializer.nextEvent(stream);
            if (event == null) {
                break;
            }
            out.add(event);
        }
        return out;
    }

    /**
     * @return the event of the binlog that carries the compressed transaction
     * @throws IOException when the file cannot be read
     */
    private static Event payload() throws IOException {
        for (Event event : events()) {
            if (((EventHeaderV4) event.getHeader()).getEventType() == EventType.TRANSACTION_PAYLOAD) {
                return event;
            }
        }
        throw new AssertionError("the fixture does not carry a compressed transaction");
    }

    @Test
    @DisplayName("real binlog replay: the compressed transaction carries the events of the transaction")
    void theTransactionCarriesItsEvents() throws IOException {
        TransactionPayloadEventData data = (TransactionPayloadEventData)
                com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.EventDataWrapper.internal(
                        payload().getData());

        assertFalse(data.getUncompressedEvents().isEmpty(), "the transaction carries its events");
    }

    @Test
    @DisplayName("real binlog replay: the compressed transaction is not consumed")
    void theCompressedTransactionIsNotConsumed() throws IOException {
        BinlogEventRouter router =
                new BinlogEventRouter(new MySqlSourceConfig(), new TableMapRegistry(), new UnusedCache());

        CompressedTransactionException failure =
                assertThrows(CompressedTransactionException.class, () -> router.route(payload()));

        assertTrue(
                failure.getMessage().contains("binlog_transaction_compression"),
                "the reason has to tell what to change: " + failure.getMessage());
        assertEquals(0, router.lastPosition(), "the position must not move past the compressed transaction");
    }
}
