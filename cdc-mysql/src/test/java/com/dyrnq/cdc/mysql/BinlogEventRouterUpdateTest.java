package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;

/**
 * The image before an update.
 *
 * <p>An update that changes the identity of its row (its primary key changed) cannot be landed
 * with an upsert: the sink would write the new row next to the old one, and the row of the old
 * identity would stay in the destination for ever. The capture therefore publishes the image
 * before the change as well, so that the sink can remove the row the update replaces.
 */
class BinlogEventRouterUpdateTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    private static final long TABLE_ID = 4711L;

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
     * The schema of the table of the tests: {@code id}, {@code order_no} and {@code amount}.
     *
     * @param primaryKeys the primary key of the table, empty when it has none
     * @return the schema
     */
    private static TableSchema schema(List<String> primaryKeys) {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, primaryKeys.contains("id") ? 1 : 0));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, true, primaryKeys.contains("order_no") ? 2 : 0));
        columns.add(column("amount", 3, "DECIMAL(18,4)", false, true, 0));
        columns.get(1).setLength(64);
        columns.get(2).setPrecision(18);
        columns.get(2).setScale(4);
        return new TableSchema(DB, TABLE, columns, primaryKeys);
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
     * The TABLE_MAP of the table: three columns (a BIGINT, a VARCHAR and a DECIMAL).
     *
     * @return the TABLE_MAP event
     */
    private static TableMapEventData tableMap() {
        TableMapEventData data = new TableMapEventData();
        data.setDatabase(DB);
        data.setTable(TABLE);
        data.setTableId(TABLE_ID);
        data.setColumnTypes(new byte[] {8, 15, -10});
        data.setColumnMetadata(new int[] {0, 256, 1042});
        BitSet nullability = new BitSet();
        nullability.set(1);
        nullability.set(2);
        data.setColumnNullability(nullability);
        return data;
    }

    private static Event updateRows(Serializable[] before, Serializable[] after) {
        UpdateRowsEventData data = new UpdateRowsEventData();
        data.setTableId(TABLE_ID);
        data.setRows(java.util.Collections.singletonList(new java.util.AbstractMap.SimpleEntry<>(before, after)));
        return event(EventType.EXT_UPDATE_ROWS, data);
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
     * Routes an update and returns the record it published.
     *
     * @param schema the schema of the table
     * @param before the image before the change
     * @param after  the image after the change
     * @return the record
     */
    private static CdcRecord update(TableSchema schema, Serializable[] before, Serializable[] after) {
        TableMapRegistry tableMaps = new TableMapRegistry();
        tableMaps.raw().put(TABLE_ID, tableMap());
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new FixedCache(schema));

        List<CdcRecord> records = new ArrayList<>();
        records.addAll(router.route(updateRows(before, after)));
        // the transaction is committed by the XID event: the records of a transaction are
        // published as a whole
        records.addAll(router.route(xid()));
        assertEquals(1, records.size(), "the update must be published");
        return records.get(0);
    }

    @Test
    @DisplayName("an update publishes the image before the change")
    void publishesTheImageBeforeTheChange() {
        CdcRecord record = update(
                schema(List.of("id")),
                new Serializable[] {1L, "A001", new BigDecimal("10.0000")},
                new Serializable[] {2L, "A001", new BigDecimal("10.0000")});

        assertEquals("2", record.getKey(), "the key of the message is the key of the row after the change");
        assertEquals("1", record.getBeforeKey(), "the key before the change is the key of the old row");
        assertEquals(1L, ((Number) record.getBefore().get("id")).longValue());
        assertEquals("A001", record.getBefore().get("order_no"));
        assertEquals(new BigDecimal("10.0000"), record.getBefore().get("amount"));
        assertEquals(2L, ((Number) record.getRow().get("id")).longValue(), "the row is the image after the change");
    }

    @Test
    @DisplayName("the key before the change is the whole primary key")
    void theWholePrimaryKeyIsTheKeyBeforeTheChange() {
        CdcRecord record = update(
                schema(List.of("id", "order_no")),
                new Serializable[] {1L, "A001", new BigDecimal("10.0000")},
                new Serializable[] {1L, "A002", new BigDecimal("10.0000")});

        assertEquals("1|A001", record.getBeforeKey(), "the key before the change is the old primary key");
        assertEquals("1|A002", record.getKey(), "the key of the message is the new primary key");
    }

    @Test
    @DisplayName("a table without a primary key uses the whole row as the key")
    void theWholeRowIsTheKeyWithoutAPrimaryKey() {
        CdcRecord record = update(
                schema(List.of()),
                new Serializable[] {1L, "A001", new BigDecimal("10.0000")},
                new Serializable[] {1L, "A002", new BigDecimal("10.0000")});

        assertEquals("1|A001|10.0000", record.getBeforeKey(), "the key before the change is the old row");
        assertEquals("1|A002|10.0000", record.getKey(), "the key of the message is the new row");
    }

    @Test
    @DisplayName("a partial image still carries the primary key of the row before the change")
    void aPartialImageCarriesThePrimaryKey() {
        // the source sends a partial image (binlog_row_image=MINIMAL): the columns that did not
        // change are not there, but the primary key always is
        CdcRecord record = update(
                schema(List.of("id")),
                new Serializable[] {1L, AbsentValue.INSTANCE, AbsentValue.INSTANCE},
                new Serializable[] {1L, "A002", AbsentValue.INSTANCE});

        assertEquals("1", record.getBeforeKey(), "the primary key of the old row is known");
        assertEquals(1, record.getBefore().size(), "only the columns of the image are published");
        assertTrue(record.getBefore().containsKey("id"));
        assertFalse(record.getBefore().containsKey("order_no"), "a column that is not in the image is not null");
    }

    @Test
    @DisplayName("the key before the change is not known when the image of a table without a primary key is partial")
    void theKeyIsNotKnownWhenTheImageIsPartial() {
        // the table has no primary key: the key is the whole row, and a partial image does not
        // carry the columns that did not change, so the identity of the old row is unknown
        CdcRecord record =
                update(schema(List.of()), new Serializable[] {1L, "A001", AbsentValue.INSTANCE}, new Serializable[] {
                    1L, "A002", AbsentValue.INSTANCE
                });

        assertNull(record.getBeforeKey(), "the identity of the old row cannot be computed");
        assertEquals(2, record.getBefore().size(), "only the columns of the image are published");
        assertEquals("A001", record.getBefore().get("order_no"));
    }
}
