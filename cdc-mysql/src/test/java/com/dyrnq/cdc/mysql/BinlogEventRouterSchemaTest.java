package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;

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

        private TableSchema schema;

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

        /**
         * @param schema the schema the source knows from now on (the operator repaired it)
         */
        void set(TableSchema schema) {
            this.schema = schema;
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

    /**
     * The schema of the table as the JDBC knows it: the DDL has dropped the column
     * {@code scratch}, so the source is behind the position of the binlog.
     */
    private static TableSchema sourceSchemaWithoutScratch() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 1));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, false, 0));
        columns.add(column("amount", 3, "DECIMAL(18,4)", false, false, 0));
        columns.add(column("qty", 4, "INT", false, true, 0));
        columns.add(column("note", 5, "VARCHAR(64)", false, true, 0));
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
        return tableMap(withTheMetadata, false);
    }

    /**
     * The TABLE_MAP of a position.
     *
     * @param withTheMetadata whether the server sends the column names of the position
     * @param withScratch     whether the position has the column {@code scratch}
     * @return the TABLE_MAP event
     */
    private static TableMapEventData tableMap(boolean withTheMetadata, boolean withScratch) {
        return tableMap(withTheMetadata, withScratch, false);
    }

    /**
     * The TABLE_MAP of a position.
     *
     * @param withTheMetadata whether the server sends the column names of the position
     * @param withScratch     whether the position has the column {@code scratch}
     * @param renamed         whether the last column of the position was renamed (the number of
     *                        the columns is the same, the names are not)
     * @return the TABLE_MAP event
     */
    private static TableMapEventData tableMap(boolean withTheMetadata, boolean withScratch, boolean renamed) {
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
        if (withScratch) {
            // the position has the column scratch: the source dropped it after the position
            data.setColumnTypes(new byte[] {8, 15, -10, 3, 15, 15});
            data.setColumnMetadata(new int[] {0, 256, 1042, 0, 0, 128});
            nullability.set(5);
        }
        if (!withTheMetadata) {
            return data;
        }
        TableMapEventMetadata metadata = new TableMapEventMetadata();
        List<String> names;
        if (withScratch) {
            names = List.of("id", "order_no", "amount", "qty", "note", "scratch");
        } else if (renamed) {
            names = List.of("id", "order_no", "amount", "qty", "remark");
        } else {
            names = List.of("id", "order_no", "amount", "qty", "note");
        }
        metadata.setColumnNames(names);
        // a set bit means that the column is unsigned
        BitSet signedness = new BitSet();
        signedness.set(0);
        metadata.setSignedness(signedness);
        metadata.setSimplePrimaryKeys(List.of(0));
        data.setEventMetadata(metadata);
        return data;
    }

    private static Event writeRows() {
        return writeRows(false);
    }

    private static Event writeRows(boolean withScratch) {
        return event(EventType.EXT_WRITE_ROWS, writeRowsData(withScratch));
    }

    /**
     * The data of a row event of the position.
     *
     * @param withScratch whether the position has the column {@code scratch}
     * @return the data of the event
     */
    private static WriteRowsEventData writeRowsData(boolean withScratch) {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(TABLE_ID);
        Serializable[] row = withScratch
                ? new Serializable[] {1L, "A001", new BigDecimal("12.3456"), 3, "n1", "s1"}
                : new Serializable[] {1L, "A001", new BigDecimal("12.3456"), 3, "n1"};
        data.setRows(java.util.Collections.singletonList(row));
        return data;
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
     * An event with an explicit position in the binlog.
     *
     * @param type     the type of the event
     * @param data     the data of the event
     * @param position the position of the event in the binlog
     * @return the event
     */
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
     * The result of a replay: the router (its counters) and the records it published.
     */
    private static final class Run {

        private final BinlogEventRouter router;

        private final List<CdcRecord> records;

        /**
         * The failure of the routing, {@code null} when the rows could be decoded.
         *
         * <p>A row that cannot be decoded is not consumed: the capture cuts the connection and
         * reads the transaction again, so the routing fails instead of publishing a partial
         * transaction.
         */
        private final UndecodableRowException failure;

        Run(BinlogEventRouter router, List<CdcRecord> records, UndecodableRowException failure) {
            this.router = router;
            this.records = records;
            this.failure = failure;
        }
    }

    /**
     * Routes the row of the position and collects the records.
     *
     * @param withTheMetadata whether the server sends the column names of the position
     * @return the router and the records
     */
    private static Run route(boolean withTheMetadata) {
        return route(withTheMetadata, false);
    }

    /**
     * Routes the row of the position and collects the records.
     *
     * @param withTheMetadata whether the server sends the column names of the position
     * @param withScratch     whether the position has the column {@code scratch} (the source
     *                        dropped it after the position)
     * @return the router and the records
     */
    private static Run route(boolean withTheMetadata, boolean withScratch) {
        return route(withTheMetadata, withScratch, false);
    }

    /**
     * Routes the row of the position and collects the records.
     *
     * @param withTheMetadata whether the server sends the column names of the position
     * @param withScratch     whether the position has the column {@code scratch} (the source
     *                        dropped it after the position)
     * @param renamed         whether the last column of the position was renamed
     * @return the router and the records
     */
    private static Run route(boolean withTheMetadata, boolean withScratch, boolean renamed) {
        TableMapRegistry tableMaps = new TableMapRegistry();
        tableMaps.raw().put(TABLE_ID, tableMap(withTheMetadata, withScratch, renamed));
        TableSchema schema = withScratch ? sourceSchemaWithoutScratch() : sourceSchema();
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new AheadCache(schema));

        List<CdcRecord> records = new ArrayList<>();
        UndecodableRowException failure = null;
        try {
            records.addAll(router.route(writeRows(withScratch)));
            // the transaction is committed by the XID event: the records of a transaction are
            // published as a whole
            records.addAll(router.route(xid()));
        } catch (UndecodableRowException e) {
            failure = e;
        }
        return new Run(router, records, failure);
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
        assertEquals("v2:i1:1", record.getKey(), "the primary key comes from the binlog");
        assertEquals(0, run.router.schemaMismatch(), "the schema guard must not drop the row");
        assertEquals(0, run.router.blockedRows(), "no row may be blocked");
    }

    @Test
    @DisplayName("without the column names of the binlog the row is not consumed, the capture is blocked")
    void blocksTheRowWithoutTheMetadata() {
        Run run = route(false);

        assertNotNull(run.failure, "the capture must be blocked on the row");
        assertTrue(run.failure.getMessage().contains("cannot be decoded"), run.failure.getMessage());
        assertTrue(run.records.isEmpty(), "the row cannot be decoded without the schema of the position");
        assertEquals(1, run.router.schemaMismatch(), "the mismatch has to be counted");
        assertEquals(1, run.router.blockedRows(), "the blocked row has to be counted");
    }

    @Test
    @DisplayName("the rows of a position whose column was dropped after it are published, not dropped")
    void rebuildsTheSchemaOfAPositionThatHasADroppedColumn() {
        // the source dropped the column scratch after the position: the schema of the source does
        // not know it any more, but the binlog carries the type of every column of its position
        Run run = route(true, true);

        assertEquals(1, run.records.size(), "the row must not be dropped");
        CdcRecord record = run.records.get(0);
        assertEquals(OpType.INSERT, record.getOp());
        assertEquals(6, record.getRow().size(), "the row carries the columns of the position");
        assertEquals("s1", record.getRow().get("scratch"), "the column of the position is there");
        assertEquals("A001", record.getRow().get("order_no"), "the columns are not shifted");
        assertEquals(new BigDecimal("12.3456"), record.getRow().get("amount"));
        assertEquals("v2:i1:1", record.getKey(), "the primary key comes from the binlog");
        assertEquals(0, run.router.schemaMismatch(), "the schema guard must not drop the row");
        assertEquals(0, run.router.blockedRows(), "no row may be blocked");
    }

    @Test
    @DisplayName("the rows of a position whose column was dropped after it are not consumed without the metadata")
    void blocksTheRowOfADroppedColumnWithoutTheMetadata() {
        Run run = route(false, true);

        assertNotNull(run.failure, "the capture must be blocked on the row");
        assertTrue(run.records.isEmpty(), "the row cannot be decoded without the schema of the position");
        assertEquals(1, run.router.schemaMismatch(), "the mismatch has to be counted");
        assertEquals(1, run.router.blockedRows(), "the blocked row has to be counted");
    }

    @Test
    @DisplayName("the rows of a position whose column was renamed are decoded against the columns of the position")
    void rebuildsTheSchemaOfAPositionWhoseColumnWasRenamed() {
        // the source renamed a column: the number of the columns is the same, so the count alone
        // does not tell the two apart - the values would land in the wrong columns
        Run run = route(true, false, true);

        assertEquals(1, run.records.size(), "the row must not be dropped");
        CdcRecord record = run.records.get(0);
        assertEquals(5, record.getRow().size(), "the row carries the columns of the position");
        assertTrue(record.getRow().containsKey("remark"), "the column of the position is there");
        assertFalse(record.getRow().containsKey("note"), "the column of the source is not");
        assertEquals("n1", record.getRow().get("remark"), "the value is not shifted");
        assertEquals("A001", record.getRow().get("order_no"), "the columns are not shifted");
        assertEquals(0, run.router.schemaMismatch(), "the schema guard must not drop the row");
        assertEquals(0, run.router.blockedRows(), "no row may be blocked");
    }

    @Test
    @DisplayName("the offset does not pass the row that cannot be decoded, the capture goes on after the repair")
    void theOffsetDoesNotPassTheRowThatCannotBeDecoded() {
        TableMapRegistry tableMaps = new TableMapRegistry();
        // the source does not send the column names of the position (binlog_row_metadata is not
        // FULL) and its schema is ahead of the position (a DDL added a column): the schema of
        // the position cannot be rebuilt, so the row cannot be decoded
        tableMaps.raw().put(TABLE_ID, tableMap(false));
        AheadCache cache = new AheadCache(sourceSchema());
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, cache);

        RotateEventData rotate = new RotateEventData();
        rotate.setBinlogFilename("binlog.000001");
        router.route(event(EventType.ROTATE, rotate, 100));
        GtidEventData gtid = new GtidEventData();
        gtid.setGtid("11111111-1111-1111-1111-111111111111:1");
        router.route(event(EventType.GTID, gtid, 120));

        UndecodableRowException failure = assertThrows(
                UndecodableRowException.class,
                () -> router.route(event(EventType.EXT_WRITE_ROWS, writeRowsData(false), 140)));
        assertTrue(failure.getMessage().contains("cannot be decoded"), failure.getMessage());
        assertEquals(140, router.lastPosition(), "the position must not move past the row that cannot be decoded");
        BinlogOffset resume = router.resumeOffset();
        assertNotNull(resume, "the capture has to resume somewhere");
        assertEquals(120, resume.getPosition(), "the transaction is read again from its beginning");
        assertEquals("binlog.000001", resume.getFile(), "the resume is in the file of the transaction");

        // the operator repairs the source: it sends the column names of the position and its
        // schema is the one of the position again
        tableMaps.raw().put(TABLE_ID, tableMap(true));
        cache.set(sourceSchemaWithoutScratch());

        List<CdcRecord> records = new ArrayList<>();
        records.addAll(router.route(event(EventType.EXT_WRITE_ROWS, writeRowsData(false), 140)));
        records.addAll(router.route(event(EventType.XID, new XidEventData(), 160)));

        assertEquals(1, records.size(), "the row is published once the source can be decoded");
        assertEquals("A001", records.get(0).getRow().get("order_no"));
        assertTrue(
                router.resumeOffset().getPosition() > 140, "the offset goes past the row once it has been published");
    }
}
