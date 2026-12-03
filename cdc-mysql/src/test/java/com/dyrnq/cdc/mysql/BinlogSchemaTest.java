package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;

/**
 * The schema of a table is rebuilt from the binlog when the source is ahead of the capture.
 *
 * <p>The situation: the capture resumes at a position that lies before a DDL. The JDBC metadata
 * only knows the schema of the table <i>now</i> (the DDL has been applied to the source), so the
 * columns of the schema and the ones of the TABLE_MAP do not match - and the schema guard would
 * drop the rows of that window, which means that the data is lost (the offset moves past them).
 * The binlog knows the columns of its own position, so the schema is rebuilt from them.
 */
class BinlogSchemaTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    /**
     * The schema of the table as the JDBC knows it: the DDL has added the column {@code scratch}.
     */
    private static TableSchema jdbcSchema() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 1));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, false, 0));
        columns.add(column("amount", 3, "DECIMAL(18,4)", false, false, 0));
        columns.add(column("qty", 4, "INT", false, true, 0));
        columns.add(column("note", 5, "TEXT", false, true, 0));
        columns.add(column("scratch", 6, "VARCHAR(32)", false, true, 0));
        columns.get(1).setLength(64);
        columns.get(2).setPrecision(18);
        columns.get(2).setScale(4);
        return new TableSchema(DB, TABLE, columns, List.of("id"));
    }

    /**
     * The schema of the table as the JDBC knows it: it is the schema of the position, nothing
     * changed on the source.
     */
    private static TableSchema positionSchema() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 1));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, false, 0));
        columns.add(column("amount", 3, "DECIMAL(18,4)", false, false, 0));
        columns.add(column("qty", 4, "INT", false, true, 0));
        columns.add(column("note", 5, "TEXT", false, true, 0));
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
     * not exist yet.
     */
    private static TableMapEventData tableMap() {
        TableMapEventData data = new TableMapEventData();
        data.setDatabase(DB);
        data.setTable(TABLE);
        data.setColumnTypes(new byte[] {8, 15, -10, 3, -2});
        data.setColumnMetadata(new int[] {0, 256, 1042, 0, 0});
        BitSet nullability = new BitSet();
        nullability.set(3);
        nullability.set(4);
        data.setColumnNullability(nullability);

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

    @Test
    @DisplayName("the schema of the position is rebuilt from the column names of the binlog")
    void rebuildFromTheBinlog() {
        TableSchema rebuilt = BinlogSchema.from(jdbcSchema(), tableMap());

        assertEquals(5, rebuilt.size(), "the schema must have the columns of the position");
        assertEquals(
                List.of("id", "order_no", "amount", "qty", "note"),
                rebuilt.getColumns().stream().map(ColumnMeta::getName).toList());
        assertEquals(List.of("id"), rebuilt.getPrimaryKeys());
        assertTrue(rebuilt.column(0).isPrimaryKey(), "the primary key comes from the binlog");
        assertFalse(rebuilt.column(1).isPrimaryKey());
        assertTrue(rebuilt.column(0).isUnsigned(), "the signedness comes from the binlog");
        assertFalse(rebuilt.column(1).isUnsigned());
        assertFalse(rebuilt.column(1).isNullable(), "the nullability comes from the binlog");
        assertTrue(rebuilt.column(3).isNullable());
        assertEquals("VARCHAR(64)", rebuilt.column(1).getTypeName(), "the types come from the source");
        assertEquals(64, rebuilt.column(1).getLength());
    }

    @Test
    @DisplayName("without the column names of the binlog there is nothing to rebuild")
    void withoutTheMetadata() {
        TableMapEventData data = tableMap();
        data.setEventMetadata(null);
        assertNull(BinlogSchema.from(jdbcSchema(), data), "the server does not send the column names");

        TableMapEventData empty = tableMap();
        empty.getEventMetadata().setColumnNames(List.of());
        assertNull(BinlogSchema.from(jdbcSchema(), empty));
    }

    @Test
    @DisplayName("a column of the binlog that the source does not know is rebuilt from the binlog")
    void unknownColumn() {
        // the source dropped a column after the position: the type of the column is not in the
        // schema of the source any more, but the binlog carries the type of every column of its
        // own position, so the column can be decoded
        TableMapEventData data = tableMap();
        data.getEventMetadata().setColumnNames(List.of("id", "order_no", "amount", "qty", "gone"));

        TableSchema rebuilt = BinlogSchema.from(jdbcSchema(), data);

        assertNotNull(rebuilt, "the schema of the position can be rebuilt");
        assertEquals(5, rebuilt.size());
        ColumnMeta gone = rebuilt.column("gone");
        assertNotNull(gone, "the column of the position is there");
        assertEquals("CHAR", gone.getTypeName(), "the type comes from the binlog");
        assertEquals(0, gone.getLength(), "the size of a string is the metadata of the binlog");
        assertTrue(gone.isNullable(), "the nullability comes from the binlog");
        assertFalse(gone.isUnsigned(), "the signedness comes from the binlog");
    }

    @Test
    @DisplayName("the columns the source knows keep the types of the source")
    void theKnownColumnsKeepTheirTypes() {
        TableMapEventData data = tableMap();
        data.getEventMetadata().setColumnNames(List.of("id", "order_no", "amount", "qty", "gone"));

        TableSchema rebuilt = BinlogSchema.from(jdbcSchema(), data);

        assertEquals("VARCHAR(64)", rebuilt.column("order_no").getTypeName(), "the type comes from the source");
        assertEquals(64, rebuilt.column("order_no").getLength());
        assertEquals(18, rebuilt.column("amount").getPrecision(), "the precision comes from the source");
        assertEquals(4, rebuilt.column("amount").getScale());
    }

    @Test
    @DisplayName("a table that cannot be read has no schema to rebuild")
    void withoutTheSourceSchema() {
        assertNull(BinlogSchema.from(null, tableMap()));
    }

    @Test
    @DisplayName("the reason of a drop says that the source does not send the column names")
    void tellsThatTheColumnNamesAreMissing() {
        TableMapEventData data = tableMap();
        data.setEventMetadata(null);

        String reason = BinlogSchema.notRebuildable(jdbcSchema(), data);

        assertNotNull(reason, "the schema cannot be rebuilt, so there is a reason");
        assertTrue(
                reason.contains("binlog_row_metadata"), "the reason has to name the setting of the source: " + reason);
    }

    @Test
    @DisplayName("there is no reason when the column of the position is gone")
    void tellsTheColumnThatIsGone() {
        // the column was dropped after the position: the binlog knows its type, so the schema of
        // the position can be rebuilt and there is no reason to drop the rows of that window
        TableMapEventData data = tableMap();
        data.getEventMetadata().setColumnNames(List.of("id", "order_no", "amount", "qty", "gone"));

        assertNull(BinlogSchema.notRebuildable(jdbcSchema(), data), "the schema of the position can be rebuilt");
    }

    @Test
    @DisplayName("there is no reason when the schema of the position can be rebuilt")
    void hasNoReasonWhenTheSchemaCanBeRebuilt() {
        assertNull(BinlogSchema.notRebuildable(jdbcSchema(), tableMap()), "the schema of the position can be rebuilt");
    }

    @Test
    @DisplayName("the schema of the source is the schema of the position when the columns are the same")
    void matchesThePosition() {
        assertTrue(BinlogSchema.matches(positionSchema(), tableMap()), "the source did not change");
    }

    @Test
    @DisplayName("the schema of the source is not the schema of the position when a column was added")
    void doesNotMatchWhenAColumnWasAdded() {
        // the position has five columns, the source has six (the DDL added one)
        assertFalse(BinlogSchema.matches(jdbcSchema(), tableMap()));
    }

    @Test
    @DisplayName("the schema of the source is not the schema of the position when a column was dropped")
    void doesNotMatchWhenAColumnWasDropped() {
        // the position has five columns, the source has four (the DDL dropped one)
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 1));
        columns.add(column("order_no", 2, "VARCHAR(64)", false, false, 0));
        columns.add(column("amount", 3, "DECIMAL(18,4)", false, false, 0));
        columns.add(column("qty", 4, "INT", false, true, 0));
        TableSchema dropped = new TableSchema(DB, TABLE, columns, List.of("id"));

        assertFalse(BinlogSchema.matches(dropped, tableMap()));
    }

    @Test
    @DisplayName("the schema of the source is not the schema of the position when a column was renamed")
    void doesNotMatchWhenAColumnWasRenamed() {
        // the same number of columns, but not the same columns: the rows would be decoded against
        // the wrong columns
        TableMapEventData data = tableMap();
        data.getEventMetadata().setColumnNames(List.of("id", "order_no", "amount", "qty", "remark"));

        assertFalse(BinlogSchema.matches(positionSchema(), data));
    }

    @Test
    @DisplayName("without the column names only the number of the columns is compared")
    void matchesWithoutTheMetadata() {
        TableMapEventData data = tableMap();
        data.setEventMetadata(null);

        assertTrue(BinlogSchema.matches(positionSchema(), data), "the count is the same");
        assertFalse(BinlogSchema.matches(jdbcSchema(), data), "the count is not the same");
        assertFalse(BinlogSchema.matches(null, data), "there is no schema of the source");
    }
}
