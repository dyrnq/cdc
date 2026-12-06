package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Tests of the landing of a source whose schema changes.
 *
 * <p>A table that gains a column has a column that the mapping of the index does not know: the
 * cluster maps it by itself, and it maps a decimal to a floating point number, so the digits of
 * the value are lost without anybody noticing. The mapping of the index has to follow the source,
 * and the values have to be checked against the mapping that the cluster has.
 *
 * <p>They do not need a cluster: the cluster of the tests keeps the mapping of the index in
 * memory and records what the landing sends to it.
 */
class EsSinkSchemaTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * The schema of the table before it gained a column: it has the id only.
     */
    private static final TableSchemaInfo ONLY_ID = new TableSchemaInfo(
            List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of("id"));

    /**
     * The schema of the table after it gained a decimal column of a high precision.
     */
    private static final TableSchemaInfo WITH_AMOUNT = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 30, 4, 0, true, false, false)),
            List.of("id"));

    private static SinkRecord record(long id, TableSchemaInfo schema, Map<String, Object> row) {
        return new SinkRecord(
                "flink.demo.t_order",
                String.valueOf(id),
                OpType.INSERT,
                "demo",
                "t_order",
                "",
                1700000000000L,
                row,
                schema);
    }

    private static EsSinkWriter writer(FakeCluster cluster) {
        EsSinkOptions options = EsSinkOptions.from(SpiOptions.of(Map.of("index-pattern", "t_order")));
        return new EsSinkWriter(options, cluster);
    }

    @Test
    @DisplayName("a column that the source gained is added to the mapping of the index")
    void aColumnThatTheSourceGained() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster)) {
            // the index is created with the schema of the source: it has the id only
            writer.write(List.of(record(1L, ONLY_ID, Map.of("id", 1L))));

            // the source gained a column: the mapping of the index has to be updated with it
            SinkRecord second =
                    record(2L, WITH_AMOUNT, Map.of("id", 2L, "amount", new BigDecimal("12345678901234567890.1234")));
            int bulks = cluster.bulks.size();
            NonRetryableException failure = assertThrows(
                    NonRetryableException.class,
                    () -> writer.write(List.of(second)),
                    "the value was sent to the cluster");
            assertTrue(
                    failure.getMessage().contains("amount"),
                    "the failure does not say which column is broken: " + failure.getMessage());
            assertEquals(bulks, cluster.bulks.size(), "the value that the field cannot carry was sent to the cluster");
        }

        assertEquals(1, cluster.updates.size(), "the mapping of the index was not updated");
        JsonNode properties = MAPPER.readTree(cluster.updates.get(0)).path("properties");
        assertEquals("scaled_float", properties.path("amount").path("type").asText());
        assertEquals(10000d, properties.path("amount").path("scaling_factor").asDouble(), 0.0001d);
        // the mapping of the index holds the column, and the landing reads it again
        assertEquals(
                "scaled_float",
                cluster.mapping("t_order")
                        .path("t_order")
                        .path("mappings")
                        .path("properties")
                        .path("amount")
                        .path("type")
                        .asText());
    }

    @Test
    @DisplayName("a value that the new column carries is written")
    void aValueThatTheNewColumnCarries() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster)) {
            writer.write(List.of(record(1L, ONLY_ID, Map.of("id", 1L))));
            writer.write(List.of(record(2L, WITH_AMOUNT, Map.of("id", 2L, "amount", new BigDecimal("10.5000")))));
        }

        assertEquals(1, cluster.updates.size(), "the mapping of the index was not updated");
        assertEquals(2, cluster.bulks.size(), "the two changes were not written");
        assertTrue(
                cluster.bulks.get(1).contains("10.5000"),
                "the value of the new column is not in the bulk: " + cluster.bulks.get(1));
    }

    @Test
    @DisplayName("the columns that the source gained are added to the mapping of an index that exists")
    void theColumnsThatTheSourceGainedAreAddedToAnIndexThatExists() throws Exception {
        FakeCluster cluster = new FakeCluster();
        // the index exists already: a run that saw only the id created it
        cluster.create("t_order", "{\"mappings\":{\"properties\":{\"id\":{\"type\":\"long\"}}}}");
        try (EsSinkWriter writer = writer(cluster)) {
            writer.write(List.of(record(1L, WITH_AMOUNT, Map.of("id", 1L, "amount", new BigDecimal("10.5000")))));
        }

        assertEquals(1, cluster.updates.size(), "the mapping of the index was not updated");
        JsonNode properties = MAPPER.readTree(cluster.updates.get(0)).path("properties");
        assertEquals("scaled_float", properties.path("amount").path("type").asText());
        assertEquals(10000d, properties.path("amount").path("scaling_factor").asDouble(), 0.0001d);
    }

    @Test
    @DisplayName("the mapping of the index is read again only when the source changed")
    void theMappingIsReadAgainOnlyWhenTheSourceChanged() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster)) {
            writer.write(List.of(record(1L, ONLY_ID, Map.of("id", 1L))));
            int reads = cluster.reads;
            writer.write(List.of(record(2L, ONLY_ID, Map.of("id", 2L))));
            writer.write(List.of(record(3L, ONLY_ID, Map.of("id", 3L))));
            assertEquals(reads, cluster.reads, "the mapping of the index is read again for nothing");
        }
    }

    /**
     * A cluster that keeps the mapping of the index in memory.
     *
     * <p>It records what the landing sends to it: the mapping it writes, the mapping it updates
     * and the bulks it sends.
     */
    private static final class FakeCluster implements EsCluster {

        /**
         * The mapping of every index, by the name of the index.
         */
        private final Map<String, ObjectNode> mappings = new LinkedHashMap<>();

        /**
         * The mappings that the landing updated.
         */
        private final List<String> updates = new ArrayList<>();

        /**
         * The bulks that the landing sent.
         */
        private final List<String> bulks = new ArrayList<>();

        /**
         * The number of times the landing read the mapping of an index.
         */
        private int reads;

        @Override
        public boolean exists(String index) {
            return mappings.containsKey(index);
        }

        @Override
        public JsonNode mapping(String index) {
            reads++;
            ObjectNode root = MAPPER.createObjectNode();
            ObjectNode mappings = root.putObject(index);
            mappings.set("mappings", this.mappings.getOrDefault(index, MAPPER.createObjectNode()));
            return root;
        }

        @Override
        public void create(String index, String body) throws IOException {
            JsonNode parsed = MAPPER.readTree(body);
            ObjectNode mappings = MAPPER.createObjectNode();
            ObjectNode properties = MAPPER.createObjectNode();
            parsed.path("mappings")
                    .path("properties")
                    .fields()
                    .forEachRemaining(entry -> properties.set(entry.getKey(), entry.getValue()));
            mappings.set("properties", properties);
            this.mappings.put(index, mappings);
        }

        @Override
        public void updateMapping(String index, String body) throws IOException {
            updates.add(body);
            JsonNode parsed = MAPPER.readTree(body);
            ObjectNode mappings = this.mappings.computeIfAbsent(index, key -> MAPPER.createObjectNode());
            ObjectNode properties = (ObjectNode) mappings.get("properties");
            if (properties == null) {
                properties = MAPPER.createObjectNode();
                mappings.set("properties", properties);
            }
            merge(properties, parsed.path("properties"));
        }

        @Override
        public List<EsBulkFailure> bulk(String body) {
            bulks.add(body);
            return List.of();
        }

        @Override
        public void close() {}
    }

    /**
     * Adds the properties of a mapping to the properties of an index.
     *
     * @param target     the properties of the index
     * @param properties the properties to add
     */
    private static void merge(ObjectNode target, JsonNode properties) {
        properties.fields().forEachRemaining(entry -> target.set(entry.getKey(), entry.getValue()));
    }
}
