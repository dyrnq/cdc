package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;

/**
 * Unit tests of {@link RowDecoder}.
 *
 * <p>The focus is the <b>column order alignment</b>: the row array of the binlog is either
 * "compact" (only holding the columns that appear in the row image) or aligned by column index.
 * Here we verify that both cases give the correct column name binding.
 */
class RowDecoderTest {

    private static ColumnMeta column(String name, int jdbcType) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        return column;
    }

    private static TableSchema schema() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", Types.BIGINT));
        columns.add(column("order_no", Types.VARCHAR));
        columns.add(column("amount", Types.DECIMAL));
        columns.add(column("qty", Types.INTEGER));
        return new TableSchema("demo", "t_order", columns, List.of("id"));
    }

    private static TableMapEventData tableMap() {
        TableMapEventData data = new TableMapEventData();
        data.setTableId(1L);
        data.setDatabase("demo");
        data.setTable("t_order");
        data.setColumnTypes(new byte[] {8, 15, 3, 3});
        // VARCHAR(64) utf8mb4 -> metadata = 64*4 = 256 (2 bytes length prefix)
        data.setColumnMetadata(new int[] {0, 256, 0, 0});
        return data;
    }

    @Test
    @DisplayName("binds the column names in column order, the key order equals the table column order")
    void bindsColumnNamesInOrder() {
        Serializable[] row = {1001L, "A001", new BigDecimal("12345.6789"), 3};
        Map<String, Object> values = new RowDecoder().decode(schema(), tableMap(), row);

        assertEquals(Arrays.asList("id", "order_no", "amount", "qty"), new ArrayList<>(values.keySet()));
        assertEquals(1001L, values.get("id"));
        assertEquals("A001", values.get("order_no"));
        assertEquals(new BigDecimal("12345.6789"), values.get("amount"));
        assertEquals(3, values.get("qty"));
    }

    @Test
    @DisplayName("the absent columns (AbsentValue) are rendered as null, the key is kept")
    void absentColumnsBecomeNull() {
        Serializable[] row = {1001L, AbsentValue.INSTANCE, new BigDecimal("1.0000"), AbsentValue.INSTANCE};
        Map<String, Object> values = new RowDecoder().decode(schema(), tableMap(), row);

        assertTrue(values.containsKey("order_no"));
        assertNull(values.get("order_no"));
        assertTrue(values.containsKey("qty"));
        assertNull(values.get("qty"));
        assertEquals(1001L, values.get("id"));
    }

    @Test
    @DisplayName("the columns that are not in the image of the row are named")
    void namesTheColumnsThatAreNotInTheImage() {
        Serializable[] row = {1001L, AbsentValue.INSTANCE, new BigDecimal("1.0000"), AbsentValue.INSTANCE};

        assertEquals(
                Arrays.asList("order_no", "qty"),
                new RowDecoder().absentColumns(schema(), row),
                "the columns that are not in the image are the ones whose value is not known");
    }

    @Test
    @DisplayName("a row that carries the whole image has no column that is missing")
    void aWholeRowHasNoMissingColumn() {
        Serializable[] row = {1001L, "A001", new BigDecimal("1.0000"), 3};

        assertTrue(new RowDecoder().absentColumns(schema(), row).isEmpty());
    }

    @Test
    @DisplayName("a row that is shorter than the table does not carry the columns that are missing")
    void aShortRowDoesNotCarryTheColumns() {
        Serializable[] row = {1001L, "A001"};

        assertEquals(Arrays.asList("amount", "qty"), new RowDecoder().absentColumns(schema(), row));
    }

    @Test
    @DisplayName("the NULL columns are rendered as null, the key is kept")
    void nullColumnsBecomeNull() {
        Serializable[] row = {1001L, null, new BigDecimal("1.0000"), null};
        Map<String, Object> values = new RowDecoder().decode(schema(), tableMap(), row);

        assertEquals(4, values.size());
        assertNull(values.get("order_no"));
        assertNull(values.get("qty"));
    }

    @Test
    @DisplayName("when the row array is shorter than the table column count, the extra columns are handled as null")
    void shortRow() {
        Serializable[] row = {1001L, "A001"};
        Map<String, Object> values = new RowDecoder().decode(schema(), tableMap(), row);

        assertEquals(4, values.size());
        assertNull(values.get("amount"));
        assertNull(values.get("qty"));
    }

    @Test
    @DisplayName("decoding works without a TABLE_MAP (by column order, the metadata defaults)")
    void withoutTableMap() {
        Serializable[] row = {1001L, "A001", new BigDecimal("1.0000"), 3};
        Map<String, Object> values = new RowDecoder().decode(schema(), null, row);

        assertEquals(4, values.size());
        assertEquals("A001", values.get("order_no"));
    }

    @Test
    @DisplayName("the column metadata drives the rendering precision of the time types")
    void binlogMetaDrivesDatetimeFormat() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("born_at", Types.TIMESTAMP));
        TableSchema schema = new TableSchema("demo", "t_order", columns, List.of());

        TableMapEventData map = new TableMapEventData();
        map.setColumnTypes(new byte[] {18});
        map.setColumnMetadata(new int[] {3});

        Serializable[] row = {java.time.LocalDateTime.of(2024, 1, 15, 13, 45, 30, 123456000)};
        Map<String, Object> values = new RowDecoder().decode(schema, map, row);

        assertEquals("2024-01-15T13:45:30.123456Z", values.get("born_at"));
    }

    @Test
    @DisplayName("the decoding result is a LinkedHashMap (it guarantees the key order in the JSON)")
    void preservesOrder() {
        Serializable[] row = {1001L, "A001", new BigDecimal("1.0000"), 3};
        Map<String, Object> values = new RowDecoder().decode(schema(), tableMap(), row);
        assertEquals(LinkedHashMap.class, values.getClass());
    }
}
