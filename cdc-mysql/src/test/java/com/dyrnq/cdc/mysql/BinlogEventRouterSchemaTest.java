package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;

/**
 * The rows of a position that lies before a DDL.
 *
 * <p>The situation: the capture resumes at a position that lies before a DDL (the DDL ran while
 * the capture was not reading), so the events it reads have the old shape, while the JDBC only
 * knows the schema of the table now. The schema guard used to drop those rows, which means that
 * the data was lost (the offset moves past them).
 *
 * <p>The binlog knows the columns of its own position (when the source sends them), so the
 * schema of the position is rebuilt from them and the rows are published.
 */
class BinlogEventRouterSchemaTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    private static final long TABLE_ID = 4711L;

    /**
     * A schema cache that knows the schema of the table as it is now: the DDL has added the column
     * {@code scratch}, so the source is ahead of the position of the binlog.
     */
    private static class AheadCache extends TableSchemaCache {

        private final TableSchema schema;

        AheadCache(TableSchema schema) {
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
     * The schema of the table as the JDBC knows it: the DDL has added the column {@code scratch}.
     */
    private static TableSchema sourceSchema() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 1));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, false, 0));
        columns.add(column("amount", 3, "DECIMAL(18,4)", false, false, 0));
        columns.add(column("qty", 4, "INT", false, true, 0));
        columns.add(column("note", 5, "VARCHAR(64)", false, true, 0));
        columns.add(column("scratch", 6, "VARCHAR(32)", false, true, 0));
        columns.get(1).setLength(64);
        columns.get(2).setPrecision(18);
        columns.get(2).setScale(4);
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
     * The TABLE_MAP of the position before the DDL: five columns, the column {@code scratch} does
     * not exist yet. The metadata of the server (the column names and the rest) is only there when
     * the source runs with {@code binlog_row_metadata=FULL}.
     */
    private static TableMapEventData tableMap(boolean withTheMetadata) {
        TableMapEventData data = new TableMapEventData();
        data.setDatabase(DB);
        data.setTable(TABLE);
        data.setTableId(TABLE_ID);
        data.setColumnTypes(new byte[] {8, 15, -10, 3, 15});
        data.setColumnMetadata(new int[] {0, 256, 1042, 0, 0});
        BitSet nullability = new BitSet();
        nullability.set(3);
        nullability.set(4);
        data.setColumnNullability(nullability);
        if (!withTheMetadata) {
            return data;
        }
        TableMapEventMetadata metadata = new TableMapEventMetadata();
        metadata.setColumnNames(List.of("id", "order_no", "amount", "qty", "note"));
        // a set bit means that the column is unsigned
        BitSet signedness = new BitSet();
        signedness.set(0);
        metadata.setSignedness(signedness);
        metadata.setSimplePrimaryKeys(List.of(0));
        data.setEventMetadata(metadata);
        return data;
    }

    private static Event writeRows() {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(TABLE_ID);
        data.setRows(java.util.Collections.singletonList(
                new Serializable[] {1L, "A001", new BigDecimal("12.3456"), 3, "n1"}));
        return event(EventType.EXT_WRITE_ROWS, data);
    }

    private static Event xid() {
        return event(EventType.XID, new com.github.shyiko.mysql.binlog.event.XidEventData());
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
     * The result of a replay: the router (its counters) and the records it published.
     */
    private static final class Run {

        private final BinlogEventRouter router;

        private final List<CdcRecord> records;

        Run(BinlogEventRouter router, List<CdcRecord> records) {
            this.router = router;
            this.records = records;
        }
    }

    /**
     * Routes the row of the position and collects the records.
     *
     * @param withTheMetadata whether the server sends the column names of the position
     * @return the router and the records
     */
    private static Run route(boolean withTheMetadata) {
        TableMapRegistry tableMaps = new TableMapRegistry();
        tableMaps.raw().put(TABLE_ID, tableMap(withTheMetadata));
        BinlogEventRouter router =
                new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new AheadCache(sourceSchema()));

        List<CdcRecord> records = new ArrayList<>();
        records.addAll(router.route(writeRows()));
        // the transaction is committed by the XID event: the records of a transaction are published
        // as a whole
        records.addAll(router.route(xid()));
        return new Run(router, records);
    }

    @Test
    @DisplayName("the rows of a position that lies before a DDL are published, not dropped")
    void rebuildsTheSchemaOfThePosition() {
        Run run = route(true);

        assertEquals(1, run.records.size(), "the row must not be dropped");
        CdcRecord record = run.records.get(0);
        assertEquals(OpType.INSERT, record.getOp());
        assertEquals(DB, record.getDb());
        assertEquals(TABLE, record.getTable());
        assertEquals(5, record.getRow().size(), "the row carries the columns of the position");
        assertFalse(record.getRow().containsKey("scratch"), "the column of the DDL is not there yet");
        assertEquals("A001", record.getRow().get("order_no"));
        assertEquals(new BigDecimal("12.3456"), record.getRow().get("amount"));
        assertEquals(1L, ((Number) record.getRow().get("id")).longValue());
        assertEquals("1", record.getKey(), "the primary key comes from the binlog");
        assertEquals(0, run.router.schemaMismatch(), "the schema guard must not drop the row");
        assertEquals(0, run.router.skippedRows(), "no row may be skipped");
    }

    @Test
    @DisplayName("without the column names of the binlog the row is dropped and counted")
    void dropsTheRowWithoutTheMetadata() {
        Run run = route(false);

        assertTrue(run.records.isEmpty(), "the row cannot be decoded without the schema of the position");
        assertEquals(1, run.router.schemaMismatch(), "the mismatch has to be counted");
        assertEquals(1, run.router.skippedRows(), "the skipped row has to be counted");
    }
}
