package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * The changes that cannot be identified are refused.
 *
 * <p>They are the changes of a table of the source that has no primary key, when the capture
 * builds no key: the identity of the row is then the key of the message, and the message has
 * none.
 */
class JdbcSinkWriterKeylessTest {

    /**
     * The schema of a table of the source that has no primary key.
     */
    private static final TableSchemaInfo NO_KEY = new TableSchemaInfo(
            List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of());

    /**
     * @param key the key of the change, may be {@code null}
     * @return the change
     */
    private static SinkRecord change(String key) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        return new SinkRecord(
                "flink.demo.t_event",
                key,
                OpType.INSERT,
                "demo",
                "t_event",
                "",
                1700000000000L,
                row,
                NO_KEY,
                null,
                null);
    }

    /**
     * @param technical whether the conflict target is the technical key column
     * @return the plan of the change
     */
    private static WritePlan plan(boolean technical) {
        return new WritePlan(List.of(), technical ? List.of(JdbcSinkOptions.KEY_COLUMN) : List.of("id"), technical);
    }

    @Test
    @DisplayName("a change without a key is refused when the conflict target is the technical key column")
    void aChangeWithoutAKeyIsRefused() {
        SinkRecord record = change(null);

        NonRetryableException failure = assertThrows(
                NonRetryableException.class,
                () -> JdbcSinkWriter.checkLandable(new JdbcSinkWriter.Action(record, plan(true))));

        assertNotNull(failure.record(), "the failure does not carry the change that cannot be landed");
        assertTrue(
                failure.getMessage().contains("has no key"),
                "the failure does not say that the change has no key: " + failure.getMessage());
    }

    @Test
    @DisplayName("a change with a key is landed")
    void aChangeWithAKeyIsLanded() {
        SinkRecord record = change("v2:i4:1");

        assertDoesNotThrow(() -> JdbcSinkWriter.checkLandable(new JdbcSinkWriter.Action(record, plan(true))));
    }

    @Test
    @DisplayName("a change without a key is landed when the conflict target is a column of the source")
    void aChangeWithoutAKeyIsLandedWhenTheConflictTargetIsAColumn() {
        SinkRecord record = change(null);

        assertDoesNotThrow(() -> JdbcSinkWriter.checkLandable(new JdbcSinkWriter.Action(record, plan(false))));
    }
}
