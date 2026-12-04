package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.io.Serializable;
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
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;

/**
 * The key of the message: the identity of a row.
 *
 * <p>The key has to tell two different rows apart. A plain join of the values of a composite key
 * cannot do that: a value that holds the separator makes the keys of two rows identical, and a
 * NULL and an empty text are the same thing in such a join.
 */
class BinlogEventRouterKeyTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    private static final long TABLE_ID = 4712L;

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
     * The schema of the table of the tests: {@code id}, {@code order_no} and {@code remark}. The
     * primary key is made of the two texts, so that a value of the key can hold the separator of
     * a plain join.
     *
     * @param primaryKeys the primary key of the table, empty when it has none
     * @return the schema
     */
    private static TableSchema schema(List<String> primaryKeys) {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 0));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, true, primaryKeys.contains("order_no") ? 1 : 0));
        columns.add(column("remark", 3, "VARCHAR(64)", false, true, primaryKeys.contains("remark") ? 2 : 0));
        columns.get(1).setLength(64);
        columns.get(2).setLength(64);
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
     * Routes the events and returns the records they published.
     *
     * @param schema the schema of the table
     * @param events the events of the transaction
     * @return the records
     */
    private static List<CdcRecord> route(TableSchema schema, Event... events) {
        TableMapRegistry tableMaps = new TableMapRegistry();
        tableMaps.raw().put(TABLE_ID, tableMap());
        BinlogEventRouter router = new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new FixedCache(schema));

        List<CdcRecord> records = new ArrayList<>();
        for (Event event : events) {
            records.addAll(router.route(event));
        }
        return records;
    }

    /**
     * Routes the insert of two rows and returns their keys.
     *
     * @param schema the schema of the table
     * @param first  the image of the first row
     * @param second the image of the second row
     * @return the two keys
     */
    private static List<String> keysOfTwoRows(TableSchema schema, Serializable[] first, Serializable[] second) {
        List<CdcRecord> records = route(schema, writeRows(first), writeRows(second), xid());
        assertEquals(2, records.size(), "the two rows must be published");
        return List.of(records.get(0).getKey(), records.get(1).getKey());
    }

    @Test
    @DisplayName("two rows of a composite key never have the same key")
    void twoRowsNeverHaveTheSameKey() {
        // the two rows are the same for a plain join of the values ("x|y|z"), they are not
        List<String> keys = keysOfTwoRows(
                schema(List.of("order_no", "remark")),
                new Serializable[] {1L, "x|y", "z"},
                new Serializable[] {2L, "x", "y|z"});

        assertNotEquals(keys.get(0), keys.get(1), "two different rows must never have the same key");
    }

    @Test
    @DisplayName("the key before the change is the key of the old row")
    void theKeyBeforeTheChange() {
        List<CdcRecord> records = route(
                schema(List.of("order_no", "remark")),
                updateRows(new Serializable[] {1L, "x|y", "z"}, new Serializable[] {1L, "x", "y|z"}),
                xid());

        assertEquals(1, records.size(), "the update must be published");
        CdcRecord record = records.get(0);
        assertNotEquals(
                record.getBeforeKey(),
                record.getKey(),
                "the row changed its identity: the two keys must not be the same");

        // the key of the old row is the key of that row, and not the key of the row that a plain
        // join cannot tell apart
        List<String> keys = keysOfTwoRows(
                schema(List.of("order_no", "remark")),
                new Serializable[] {1L, "x|y", "z"},
                new Serializable[] {2L, "x", "y|z"});
        assertEquals(keys.get(0), record.getBeforeKey(), "the key before the change is the key of the old row");
        assertNotEquals(keys.get(1), record.getBeforeKey(), "the key of the old row is not the key of another row");
    }

    @Test
    @DisplayName("a NULL and an empty text never have the same key")
    void aNullIsNotAnEmptyText() {
        // the table has no primary key: the key is the whole row, and a row can hold a NULL. The
        // two rows are the same but for the NULL and the empty text.
        List<String> keys = keysOfTwoRows(
                schema(List.of()), new Serializable[] {1L, "tag", null}, new Serializable[] {1L, "tag", ""});

        assertNotEquals(keys.get(0), keys.get(1), "a NULL and an empty text must never have the same key");
    }

    @Test
    @DisplayName("the key of a row does not depend on the other rows of the table")
    void theKeyIsStable() {
        List<String> keys = keysOfTwoRows(
                schema(List.of("order_no", "remark")),
                new Serializable[] {1L, "A001", "first"},
                new Serializable[] {2L, "A002", "second"});

        assertNotEquals(keys.get(0), keys.get(1), "the two rows are different: they cannot share the key");
        assertEquals(
                keys.get(0),
                keysOfTwoRows(
                                schema(List.of("order_no", "remark")),
                                new Serializable[] {1L, "A001", "first"},
                                new Serializable[] {2L, "A002", "second"})
                        .get(0),
                "the key of a row does not depend on the other rows of the table");
    }

    @Test
    @DisplayName("the key of a row carries the version of the encoding")
    void theKeyCarriesTheVersion() {
        List<CdcRecord> records =
                route(schema(List.of("id")), writeRows(new Serializable[] {1L, "A001", "first"}), xid());

        assertEquals(1, records.size(), "the row must be published");
        assertEquals("v2:i1:1", records.get(0).getKey());
    }
}
