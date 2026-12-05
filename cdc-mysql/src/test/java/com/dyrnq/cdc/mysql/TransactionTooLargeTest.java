package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;

/**
 * A transaction that is bigger than the memory of the capture.
 *
 * <p>The capture buffers a whole transaction in memory (the rows of a transaction are either all
 * visible or all invisible on the sink side), so a transaction that is bigger than the heap of
 * the capture cannot be read. The capture stops on such a transaction instead of dying with an
 * {@code OutOfMemoryError}: nothing is published, the position does not move past it, and the
 * log says how big the transaction is.
 */
class TransactionTooLargeTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    private static final long TABLE_ID = 4713L;

    /**
     * A schema cache that knows the schema of the table.
     */
    private static class FixedCache extends TableSchemaCache {

        private final TableSchema schema;

        FixedCache(TableSchema schema) {
            super("jdbc:mysql://127.0.0.1:1/" + DB, "cdc", "cdc");
            this.schema = schema;
        }

        @Override
        public TableSchema get(String db, String table) {
            return schema;
        }

        @Override
        public void invalidate(String db, String table) {
            // the schema of the source does not change in the test
        }
    }

    /**
     * The schema of the table of the tests: {@code id}, {@code order_no} and {@code remark}.
     *
     * @return the schema
     */
    private static TableSchema schema() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 1));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, true, 0));
        columns.add(column("remark", 3, "VARCHAR(64)", false, true, 0));
        columns.get(1).setLength(64);
        columns.get(2).setLength(64);
        return new TableSchema(DB, TABLE, columns, List.of("id"));
    }

    private static ColumnMeta column(
            String name, int ordinal, String typeName, boolean unsigned, boolean nullable, int pk) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setOrdinal(ordinal);
        column.setTypeName(typeName);
        column.setUnsigned(unsigned);
        column.setNullable(nullable);
        column.setPkOrdinal(pk);
        return column;
    }

    /**
     * The TABLE_MAP of the table: three columns (a BIGINT and two VARCHAR).
     *
     * @return the TABLE_MAP event
     */
    private static TableMapEventData tableMap() {
        TableMapEventData data = new TableMapEventData();
        data.setDatabase(DB);
        data.setTable(TABLE);
        data.setTableId(TABLE_ID);
        data.setColumnTypes(new byte[] {8, 15, 15});
        data.setColumnMetadata(new int[] {0, 256, 256});
        BitSet nullability = new BitSet();
        nullability.set(1);
        nullability.set(2);
        data.setColumnNullability(nullability);
        return data;
    }

    private static Event writeRows(Serializable[] row) {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(TABLE_ID);
        data.setRows(java.util.Collections.singletonList(row));
        return event(EventType.EXT_WRITE_ROWS, data);
    }

    private static Event xid() {
        return event(EventType.XID, new XidEventData());
    }

    private static Event event(EventType type, com.github.shyiko.mysql.binlog.event.EventData data) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(1700000000000L);
        header.setServerId(10001L);
        header.setNextPosition(200);
        header.setEventLength(80);
        return new Event(header, data);
    }

    /**
     * A record with a row of the given size.
     *
     * @param size the size of the value of the row
     * @return the record
     */
    private static CdcRecord record(int size) {
        CdcRecord record = new CdcRecord(DB, TABLE, OpType.INSERT);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("order_no", "A001");
        row.put("remark", "x".repeat(size));
        record.setRow(row);
        return record;
    }

    @Test
    @DisplayName("a transaction that is bigger than the limit is refused")
    void aTransactionThatIsBiggerThanTheLimitIsRefused() {
        TransactionAssembler assembler = new TransactionAssembler(1024L);
        assembler.begin("");

        TransactionTooLargeException failure =
                assertThrows(TransactionTooLargeException.class, () -> assembler.add(record(4096)));

        assertEquals(1024L, failure.limit(), "the exception must name the limit");
        assertTrue(failure.size() > 1024L, "the exception must name the size of the transaction");
        assertEquals(1, failure.rows(), "the exception must name the number of the rows");
        assertTrue(
                failure.getMessage().contains("max-transaction-bytes"),
                "the message must name the option: " + failure.getMessage());
    }

    @Test
    @DisplayName("a transaction without a limit is not refused")
    void aTransactionWithoutALimitIsNotRefused() {
        TransactionAssembler assembler = new TransactionAssembler();
        assembler.begin("");

        // the limit is off: the behaviour does not change, a transaction of any size is accepted
        for (int i = 0; i < 1000; i++) {
            assembler.add(record(4096));
        }
        List<CdcRecord> committed = assembler.commit();

        assertEquals(1000, committed.size(), "the whole transaction must be committed");
        assertEquals(0L, assembler.pendingBytes(), "the buffer must be empty after the commit");
    }

    @Test
    @DisplayName("the buffer is handed over when the transaction is committed")
    void theBufferIsHandedOverWhenTheTransactionIsCommitted() {
        TransactionAssembler assembler = new TransactionAssembler();
        assembler.begin("");
        assembler.add(record(16));

        List<CdcRecord> buffer = assembler.buffer();
        List<CdcRecord> committed = assembler.commit();

        // the buffer is not copied: it is handed over, and a new (empty) one takes its place
        assertSame(buffer, committed, "the buffer must be handed over, not copied");
        assertEquals(0, assembler.pendingCount(), "the new buffer must be empty");
    }

    @Test
    @DisplayName("the capture does not consume a transaction that is too big")
    void theCaptureDoesNotConsumeATransactionThatIsTooBig() {
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setMaxTransactionBytes(1024L);
        List<CdcRecord> published = new ArrayList<>();
        MySqlBinlogSource source = new MySqlBinlogSource(config, new FixedCache(schema()), published::addAll, null);
        source.tableMaps().raw().put(TABLE_ID, tableMap());

        source.onEvent(writeRows(new Serializable[] {1L, "A001", "x".repeat(4096)}));

        assertTrue(source.blocked(), "the capture must be blocked on the transaction");
        assertTrue(published.isEmpty(), "the rows of the transaction must not be published");
    }

    @Test
    @DisplayName("a transaction that fits is published")
    void aTransactionThatFitsIsPublished() {
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setMaxTransactionBytes(1024L * 1024L);
        List<CdcRecord> published = new ArrayList<>();
        MySqlBinlogSource source = new MySqlBinlogSource(config, new FixedCache(schema()), published::addAll, null);
        source.tableMaps().raw().put(TABLE_ID, tableMap());

        source.onEvent(writeRows(new Serializable[] {1L, "A001", "a remark"}));
        source.onEvent(xid());

        assertEquals(1, published.size(), "the row must be published");
    }
}
