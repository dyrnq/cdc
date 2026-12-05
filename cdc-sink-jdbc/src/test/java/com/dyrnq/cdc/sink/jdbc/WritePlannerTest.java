package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * Tests of the planner: the columns that are written and the conflict target of the upsert.
 */
class WritePlannerTest {

    private static final TableSchemaInfo SOURCE = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false)),
            List.of("id"));

    private static DestTable dest() {
        return new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                        new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                        new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false)),
                List.of("id"),
                List.of(List.of("id")));
    }

    private static SinkRecord record() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("name", "a");
        row.put("amount", new BigDecimal("1.00"));
        return new SinkRecord("flink.demo.t_order", "1", OpType.INSERT, "demo", "t_order", "", 1L, row, SOURCE);
    }

    private static WritePlanner planner(String... options) {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("url", "jdbc:mysql://127.0.0.1:3306/demo");
        for (int i = 0; i < options.length; i += 2) {
            map.put(options[i], options[i + 1]);
        }
        return new WritePlanner(JdbcSinkOptions.from(SpiOptions.of(map)));
    }

    @Test
    @DisplayName("the columns of the source are written")
    void theColumnsAreWritten() {
        WritePlan plan = planner().plan(record(), SOURCE, dest());
        assertEquals(List.of("id", "name", "amount"), plan.columnNames());
        assertEquals(List.of("id"), plan.keyColumns);
        assertEquals(false, plan.technicalKey);
    }

    @Test
    @DisplayName("a table without a primary key falls back to the technical key column")
    void theTechnicalKeyColumn() {
        TableSchemaInfo source = new TableSchemaInfo(SOURCE.columns(), List.of());
        DestTable target = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false),
                        new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                        new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                        new ColumnSchema(
                                JdbcSinkOptions.KEY_COLUMN, ColumnSchema.VARCHAR, 512, 0, 0, 0, false, true, false)),
                List.of(JdbcSinkOptions.KEY_COLUMN),
                List.of(List.of(JdbcSinkOptions.KEY_COLUMN)));
        WritePlan plan = planner().plan(record(), source, target);
        assertTrue(plan.technicalKey);
        assertEquals(List.of(JdbcSinkOptions.KEY_COLUMN), plan.keyColumns);
        assertEquals(List.of("id", "name", "amount", JdbcSinkOptions.KEY_COLUMN), plan.columnNames());
    }

    @Test
    @DisplayName("the option of the key columns overrules the primary key")
    void theKeyColumnsOverrule() {
        WritePlan plan = planner("key-columns", "name").plan(record(), SOURCE, dest());
        assertEquals(List.of("name"), plan.keyColumns);
        assertEquals(false, plan.technicalKey);
    }

    @Test
    @DisplayName("the column of the timestamp is not written by default")
    void theTimestampIsNotWritten() {
        WritePlan plan = planner().plan(record(), SOURCE, dest());
        assertTrue(plan.columnNames().stream().noneMatch("f_ts"::equals));
    }

    @Test
    @DisplayName("the column of the timestamp is written when the option is on")
    void theTimestampIsWritten() {
        DestTable target = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                        new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                        new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"),
                List.of(List.of("id")));
        WritePlan plan = planner("include-f-ts", "true").plan(record(), SOURCE, target);
        assertEquals(List.of("id", "name", "amount", "f_ts"), plan.columnNames());
    }

    @Test
    @DisplayName("a column the destination does not have is not written")
    void aColumnThatIsMissing() {
        DestTable target = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false)),
                List.of("id"),
                List.of(List.of("id")));
        WritePlan plan = planner().plan(record(), SOURCE, target);
        assertEquals(List.of("id"), plan.columnNames());
    }

    @Test
    @DisplayName("a conflict target that does not exist is refused")
    void aConflictTargetThatDoesNotExist() {
        DestTable target = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false)),
                List.of(),
                List.of());
        assertThrows(IllegalStateException.class, () -> planner().plan(record(), SOURCE, target));
    }

    @Test
    @DisplayName("the schema of a row without a header is guessed")
    void theSchemaIsGuessed() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1);
        row.put("name", "a");
        row.put("amount", new BigDecimal("1.00"));
        row.put("flag", Boolean.TRUE);
        row.put("f_ts", 1234L);
        row.put("__cdc_f_ts", 1700000000000L);
        TableSchemaInfo schema = JdbcSinkWriter.infer(row);
        assertEquals(5, schema.columns().size());
        assertEquals(ColumnSchema.INT, schema.column("id").type());
        assertEquals(ColumnSchema.TEXT, schema.column("name").type());
        assertEquals(ColumnSchema.DECIMAL, schema.column("amount").type());
        assertEquals(ColumnSchema.TINYINT, schema.column("flag").type());
        // a column of the source named f_ts is a column of the source
        assertEquals(ColumnSchema.BIGINT, schema.column("f_ts").type());
        // the technical name is not a column of the source
        assertEquals(null, schema.column("__cdc_f_ts"));
    }

    @Test
    @DisplayName("a column of the source named f_ts is written")
    void aColumnOfTheSourceNamedFtsIsWritten() {
        TableSchemaInfo source = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"));
        DestTable target = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"),
                List.of(List.of("id")));
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("f_ts", 1700000000123L);
        SinkRecord record =
                new SinkRecord("flink.demo.t_order", "1", OpType.INSERT, "demo", "t_order", "", 1L, row, source);

        WritePlan plan = planner().plan(record, source, target);

        assertEquals(List.of("id", "f_ts"), plan.columnNames());
    }

    @Test
    @DisplayName("the timestamp of the materialization is not written when the source has a column of that name")
    void theTimestampIsNotWrittenWhenTheSourceHasThatColumn() {
        TableSchemaInfo source = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"));
        DestTable target = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"),
                List.of(List.of("id")));
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("f_ts", 1700000000123L);
        row.put("__cdc_f_ts", 1700000000999L);
        SinkRecord record =
                new SinkRecord("flink.demo.t_order", "1", OpType.INSERT, "demo", "t_order", "", 1L, row, source);

        WritePlan plan = planner("include-f-ts", "true").plan(record, source, target);

        // the column of the source is the one that is written, the timestamp is not
        assertEquals(List.of("id", "f_ts"), plan.columnNames());
    }

    @Test
    @DisplayName("the value of the timestamp of the materialization is under its technical name")
    void theValueOfTheTimestampIsUnderItsTechnicalName() {
        DestTable target = new DestTable(
                "demo",
                "t_order",
                "`demo`.`t_order`",
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, false, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"),
                List.of(List.of("id")));

        WritePlan plan = planner("include-f-ts", "true").plan(record(), SOURCE, target);

        WriteColumn column = plan.columns.get(plan.columns.size() - 1);
        assertEquals("f_ts", column.name);
        assertEquals("__cdc_f_ts", column.valueKey());
    }
}
