package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Types;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;

/**
 * The definition of a column of a position is built out of the binlog alone.
 *
 * <p>It is what the capture needs when the source dropped a column after the position of an
 * event: the schema of the source does not know the column any more, but the binlog carries the
 * type of every column of its own position.
 */
class BinlogColumnTypesTest {

    /**
     * Builds a TABLE_MAP of a position.
     *
     * @param types    the type of every column
     * @param metadata the metadata of every column
     * @param names    the name of every column
     * @param charsets the charset of every column (the id 63 is the binary one)
     * @param values   the candidate values of the ENUM / SET columns
     * @return the TABLE_MAP event
     */
    private static TableMapEventData tableMap(
            byte[] types, int[] metadata, List<String> names, List<Integer> charsets, List<String[]> values) {
        TableMapEventData data = new TableMapEventData();
        data.setDatabase("demo");
        data.setTable("t_order");
        data.setColumnTypes(types);
        data.setColumnMetadata(metadata);
        TableMapEventMetadata eventMetadata = new TableMapEventMetadata();
        eventMetadata.setColumnNames(names);
        if (charsets != null) {
            eventMetadata.setColumnCharsets(charsets);
        }
        if (values != null) {
            eventMetadata.setEnumStrValues(values);
        }
        data.setEventMetadata(eventMetadata);
        return data;
    }

    @Test
    @DisplayName("the type of an integer comes from the binlog")
    void anInteger() {
        // 8 is the code of the BIGINT
        TableMapEventData tableMap = tableMap(new byte[] {8}, new int[] {0}, List.of("id"), null, null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertEquals("BIGINT", column.getTypeName());
        assertEquals(Types.BIGINT, column.getJdbcType());
        assertFalse(column.isBinary());
        assertEquals(0, column.getLength());
    }

    @Test
    @DisplayName("the size of a string is the metadata of the binlog")
    void aString() {
        // 15 is the code of the VARCHAR, the metadata is its maximum byte length
        TableMapEventData tableMap = tableMap(new byte[] {15}, new int[] {256}, List.of("order_no"), null, null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertEquals("VARCHAR", column.getTypeName());
        assertEquals(Types.VARCHAR, column.getJdbcType());
        assertEquals(256, column.getLength());
        assertEquals("varchar(256)", column.getColumnType());
    }

    @Test
    @DisplayName("the precision and the scale of a decimal come from the metadata of the binlog")
    void aDecimal() {
        // -10 is the code of the DECIMAL (246), the metadata is the precision (the low byte) and
        // the scale (the high byte)
        TableMapEventData tableMap = tableMap(new byte[] {-10}, new int[] {1042}, List.of("amount"), null, null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertEquals("DECIMAL", column.getTypeName());
        assertEquals(Types.DECIMAL, column.getJdbcType());
        assertEquals(18, column.getPrecision());
        assertEquals(4, column.getScale());
        assertEquals("decimal(18,4)", column.getColumnType());
    }

    @Test
    @DisplayName("the fractional seconds of a temporal column come from the metadata of the binlog")
    void aDateTime() {
        // 18 is the code of the DATETIME2, the metadata is the fractional seconds
        TableMapEventData tableMap = tableMap(new byte[] {18}, new int[] {3}, List.of("created_at"), null, null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertEquals("DATETIME", column.getTypeName());
        assertEquals(Types.TIMESTAMP, column.getJdbcType());
        assertEquals(3, column.getFsp());
    }

    @Test
    @DisplayName("the values of a binary column are binary")
    void aBinaryColumn() {
        // 254 is the code of the STRING, the charset 63 is the binary one
        TableMapEventData tableMap = tableMap(new byte[] {-2}, new int[] {32}, List.of("payload"), List.of(63), null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertEquals("CHAR", column.getTypeName());
        assertTrue(column.isBinary(), "the charset of the column is the binary one");
    }

    @Test
    @DisplayName("the charset of a column is the one of its own place in the list")
    void theCharsetOfAColumnThatIsNotTheFirstOne() {
        // the list of the charsets holds the columns that have one (the strings and the blobs),
        // so the first string of the table is the first charset of the list - the column before
        // it (a number) has no charset and is not in the list
        TableMapEventData tableMap =
                tableMap(new byte[] {3, 15}, new int[] {0, 64}, List.of("id", "payload"), List.of(63), null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 1, tableMap.getEventMetadata());

        assertEquals("VARCHAR", column.getTypeName());
        assertTrue(column.isBinary(), "the charset of the column is the binary one");
    }

    @Test
    @DisplayName("the candidate values of an enum are the ones of its own place in the list")
    void theCandidateValuesOfTheSecondEnum() {
        // the list of the candidate values holds one group per enum column, so the second enum
        // of the table is the second group of the list
        TableMapEventData tableMap = tableMap(
                new byte[] {3, -9, -9},
                new int[] {0, 0, 0},
                List.of("id", "state", "kind"),
                null,
                List.<String[]>of(new String[] {"new", "paid"}, new String[] {"a", "b"}));

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 2, tableMap.getEventMetadata());

        assertEquals(ColumnMeta.Kind.ENUM, column.getKind());
        assertEquals(List.of("a", "b"), column.getEnumValues(), "the values of the second enum");
    }

    @Test
    @DisplayName("the values of a BIT are binary and its length is the byte count of the value")
    void aBit() {
        // 16 is the code of the BIT, the metadata is
        // (byte count-1) << 8 | (bit count - (byte count-1)*8)
        TableMapEventData tableMap = tableMap(new byte[] {16}, new int[] {0x0102}, List.of("flags"), null, null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertEquals("BIT", column.getTypeName());
        assertEquals(Types.BIT, column.getJdbcType());
        assertTrue(column.isBinary(), "a BIT is rendered as base64");
        assertEquals(2, column.getLength(), "the value of a BIT(10) takes two bytes");
    }

    @Test
    @DisplayName("the values of a blob are binary")
    void aBlob() {
        // 252 is the code of the BLOB
        TableMapEventData tableMap = tableMap(new byte[] {-4, -4}, new int[] {0, 0}, List.of("a", "b"), null, null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 1, tableMap.getEventMetadata());

        assertEquals("BLOB", column.getTypeName());
        assertTrue(column.isBinary(), "a blob is binary");
    }

    @Test
    @DisplayName("the candidate values of an enum come from the metadata of the binlog")
    void anEnum() {
        // 247 is the code of the ENUM
        TableMapEventData tableMap = tableMap(
                new byte[] {-9}, new int[] {0}, List.of("state"), null, List.<String[]>of(new String[] {"new", "paid"
                }));

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertEquals("ENUM", column.getTypeName());
        assertEquals(ColumnMeta.Kind.ENUM, column.getKind());
        assertEquals(List.of("new", "paid"), column.getEnumValues());
    }

    @Test
    @DisplayName("a type that the binlog does not know leaves the column empty")
    void anUnknownType() {
        TableMapEventData tableMap = tableMap(new byte[] {99}, new int[] {0}, List.of("mystery"), null, null);

        ColumnMeta column = BinlogColumnTypes.from(tableMap, 0, tableMap.getEventMetadata());

        assertNull(column.getTypeName(), "there is no type to tell");
        assertEquals(0, column.getJdbcType());
    }
}
