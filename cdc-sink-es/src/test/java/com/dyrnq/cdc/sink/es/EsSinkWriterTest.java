package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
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
 * Tests of the failures of a bulk request of Elasticsearch.
 *
 * <p>A failure that is permanent is the failure of one document: the change is refused, so that
 * the policy of the landing of the sink applies (it waits for an operator, or the change goes to
 * the dead letter and the rest of the batch lands). A failure that is not known to be permanent
 * is transient: the batch is retried and nothing is lost.
 */
class EsSinkWriterTest {

    private static final TableSchemaInfo SCHEMA = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
            List.of("id"));

    private static SinkRecord record(long id) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("created_at", "2024-01-15T10:20:30.123Z");
        return new SinkRecord(
                "flink.demo.t_order",
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                "t_order",
                "",
                1700000000000L,
                row,
                SCHEMA);
    }

    @Test
    @DisplayName("a document that does not fit the mapping is refused with the change it belongs to")
    void aDocumentThatDoesNotFitTheMapping() {
        List<SinkRecord> chunk = List.of(record(1), record(2), record(3));
        List<Integer> actions = List.of(0, 1, 2);
        List<EsBulkFailure> failures =
                List.of(new EsBulkFailure(1, "document_parsing_exception", "failed to parse field [created_at]"));
        Exception failure = EsSinkWriter.failure(chunk, actions, failures);
        NonRetryableException refused = assertInstanceOf(
                NonRetryableException.class, failure, "a broken document must not be retried for ever");
        assertSame(chunk.get(1), refused.record(), "the failure does not carry the change that failed");
        assertTrue(
                refused.getMessage().contains("created_at"),
                "the failure does not say which field is broken: " + refused.getMessage());
        assertTrue(
                refused.getMessage().contains("t_order"),
                "the failure does not say which document is broken: " + refused.getMessage());
    }

    @Test
    @DisplayName("a failure that is not known to be permanent is transient")
    void aFailureThatIsNotKnownToBePermanent() {
        List<SinkRecord> chunk = List.of(record(1), record(2));
        List<Integer> actions = List.of(0, 1);
        List<EsBulkFailure> failures =
                List.of(new EsBulkFailure(0, "es_rejected_execution_exception", "the queue of the cluster is full"));
        Exception failure = EsSinkWriter.failure(chunk, actions, failures);
        assertInstanceOf(
                IOException.class, failure, "the failure of the cluster has to be retried, nothing may be lost");
    }

    @Test
    @DisplayName("a transient failure among the permanent ones keeps the batch transient")
    void aTransientFailureAmongThePermanentOnes() {
        List<SinkRecord> chunk = List.of(record(1), record(2));
        List<Integer> actions = List.of(0, 1);
        List<EsBulkFailure> failures = List.of(
                new EsBulkFailure(0, "document_parsing_exception", "failed to parse field [created_at]"),
                new EsBulkFailure(1, "cluster_block_exception", "blocked by: read-only-allow-delete"));
        Exception failure = EsSinkWriter.failure(chunk, actions, failures);
        assertInstanceOf(IOException.class, failure, "the rule is conservative: an unknown failure is a transient one");
    }

    @Test
    @DisplayName("the change of an item is the one whose action it is")
    void theChangeOfAnItem() {
        List<SinkRecord> chunk = List.of(record(1), record(2), record(3));
        // the second change carries two actions (the document of the old identity is removed
        // before the new one is written)
        List<Integer> actions = List.of(0, 1, 3);
        assertSame(chunk.get(0), EsSinkWriter.recordOf(chunk, actions, 0));
        assertSame(chunk.get(1), EsSinkWriter.recordOf(chunk, actions, 1));
        assertSame(chunk.get(1), EsSinkWriter.recordOf(chunk, actions, 2));
        assertSame(chunk.get(2), EsSinkWriter.recordOf(chunk, actions, 3));
    }

    @Test
    @DisplayName("a change that carries two actions is counted twice")
    void aChangeThatCarriesTwoActions() {
        // A change whose row changed its identity removes the document of the old identity and
        // writes the new one: the request holds two actions for it, and the answer holds two
        // items for it.
        StringBuilder body = new StringBuilder();
        SinkRecord record = new SinkRecord(
                "flink.demo.t_order",
                "2",
                OpType.UPDATE_AFTER,
                "demo",
                "t_order",
                "",
                1700000000000L,
                Map.of("id", 2L, "created_at", "2024-01-15T10:20:30.123Z"),
                SCHEMA,
                Map.of("id", 1L, "created_at", "2024-01-15T10:20:30.123Z"),
                "1");
        int actions = EsDocuments.append(
                body, "t_order", record, false, false, EsMapping.fields(SCHEMA, EsDecimal.SCALED_FLOAT));
        assertEquals(2, actions, "the change does not carry the two actions it should");
    }
}
