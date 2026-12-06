package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * The key that folds the changes of one row together.
 *
 * <p>The changes of one row of a batch are folded: only the last one of them is written, the
 * other ones are overwritten by it anyway. Two rows that share the key of the fold are folded as
 * well, and then one of them is lost without a trace.
 */
class JdbcSinkFoldKeyTest {

    /**
     * The schema of a table whose primary key is made of two columns of text.
     */
    private static final TableSchemaInfo PAIR = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("a", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, true, false),
                    new ColumnSchema("b", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, true, false)),
            List.of("a", "b"));

    /**
     * @param a the value of the first column of the key
     * @param b the value of the second column of the key
     * @return the change
     */
    private static SinkRecord change(Object a, Object b) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("a", a);
        row.put("b", b);
        return new SinkRecord(
                "flink.demo.t_pair", "a-key", OpType.INSERT, "demo", "t_pair", "", 1700000000000L, row, PAIR);
    }

    /**
     * @param a the value of the first column of the key
     * @param b the value of the second column of the key
     * @return the key of the fold of the change
     */
    private static String foldKey(Object a, Object b) {
        WritePlan plan = new WritePlan(List.of(), List.of("a", "b"), false);
        return JdbcSinkWriter.foldKey(new JdbcSinkWriter.Action(change(a, b), plan));
    }

    @Test
    @DisplayName("two rows whose values hold the separator have different keys")
    void twoRowsThatHoldTheSeparator() {
        // The values of the key were joined with a NUL: the row ("x\0y", "z") and the row
        // ("x", "y\0z") both gave "x\0y\0z", so the second row overwrote the first one.
        assertNotEquals(
                foldKey("x\0y", "z"),
                foldKey("x", "y\0z"),
                "the two rows share the key of the fold: one of them is lost");
    }

    @Test
    @DisplayName("a NULL and an empty text have different keys")
    void aNullAndAnEmptyText() {
        // A NULL and an empty text were both written as an empty text: the two rows shared
        // the key of the fold.
        assertNotEquals(
                foldKey(null, "z"),
                foldKey("", "z"),
                "a NULL and an empty text share the key of the fold: one of them is lost");
        assertNotEquals(
                foldKey("x", null),
                foldKey("x", ""),
                "a NULL and an empty text share the key of the fold: one of them is lost");
    }

    @Test
    @DisplayName("two values of different types have different keys")
    void twoValuesOfDifferentTypes() {
        // The type of a value was lost: the number 1 and the text "1" were the same key.
        assertNotEquals(
                foldKey(1, "z"),
                foldKey("1", "z"),
                "the number 1 and the text \"1\" share the key of the fold: one of them is lost");
    }

    @Test
    @DisplayName("the changes of one row share the key of the fold")
    void theChangesOfOneRow() {
        assertEquals(
                foldKey("x", "y"),
                foldKey("x", "y"),
                "the changes of one row do not share the key of the fold: the row is written twice");
    }

    @Test
    @DisplayName("the key of the message identifies the row when the conflict target is the technical key column")
    void theTechnicalKeyColumn() {
        WritePlan plan = new WritePlan(List.of(), List.of(JdbcSinkOptions.KEY_COLUMN), true);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("a", "x");
        SinkRecord first = new SinkRecord(
                "flink.demo.t_pair", "v2:s3:one", OpType.INSERT, "demo", "t_pair", "", 1700000000000L, row, PAIR);
        SinkRecord second = new SinkRecord(
                "flink.demo.t_pair", "v2:s3:two", OpType.INSERT, "demo", "t_pair", "", 1700000000000L, row, PAIR);
        SinkRecord same = new SinkRecord(
                "flink.demo.t_pair", "v2:s3:one", OpType.INSERT, "demo", "t_pair", "", 1700000000000L, row, PAIR);

        assertNotEquals(
                JdbcSinkWriter.foldKey(new JdbcSinkWriter.Action(first, plan)),
                JdbcSinkWriter.foldKey(new JdbcSinkWriter.Action(second, plan)),
                "the two rows share the key of the fold: one of them is lost");
        assertEquals(
                JdbcSinkWriter.foldKey(new JdbcSinkWriter.Action(first, plan)),
                JdbcSinkWriter.foldKey(new JdbcSinkWriter.Action(same, plan)),
                "the changes of one row do not share the key of the fold: the row is written twice");
    }
}
