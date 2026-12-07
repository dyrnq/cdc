package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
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
 * Tests of the name of the index of a table.
 *
 * <p>The name of an index is put in lower case and the characters that Elasticsearch does not
 * accept are replaced by an underscore: that is not a one to one mapping, and two tables of the
 * source can end up in the same index. The rows of the two tables would then overwrite each
 * other (the identifier of a document is the key of the row), so the name of the index carries
 * the identity of the table, and the landing refuses to write when two tables land in the same
 * index all the same.
 *
 * <p>They do not need a cluster: the cluster of the tests keeps the mapping of the index in
 * memory and records the bulks the landing sends.
 */
class EsSinkIndexTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * The schema of the table of the test.
     */
    private static final TableSchemaInfo SCHEMA = new TableSchemaInfo(
            List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of("id"));

    /**
     * A change of a table of the source.
     *
     * @param database the database of the table
     * @param table    the table
     * @param id       the key of the row
     * @return the change
     */
    private static SinkRecord record(String database, String table, long id) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        return new SinkRecord(
                "flink." + database + "." + table,
                String.valueOf(id),
                OpType.INSERT,
                database,
                table,
                "",
                1700000000000L,
                row,
                SCHEMA);
    }

    /**
     * The landing, with the options of the test.
     *
     * @param cluster the cluster of the test
     * @param values  the options of the landing
     * @return the landing
     */
    private static EsSinkWriter writer(FakeCluster cluster, Map<String, String> values) {
        return new EsSinkWriter(EsSinkOptions.from(SpiOptions.of(values)), cluster);
    }

    /**
     * The landing, with the default options.
     *
     * @param cluster the cluster of the test
     * @return the landing
     */
    private static EsSinkWriter writer(FakeCluster cluster) {
        return writer(cluster, Map.of());
    }

    @Test
    @DisplayName("two tables that differ by their case land in two indices")
    void twoTablesThatDifferByTheirCase() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster)) {
            writer.write(List.of(record("demo", "T_Order", 1), record("demo", "t_order", 1)));
        }

        assertEquals(2, cluster.bulks.size(), "the two changes were not written");
        String upper = indexOf(cluster.bulks.get(0));
        String lower = indexOf(cluster.bulks.get(1));
        assertNotEquals(
                upper,
                lower,
                "the two tables share an index: the rows of one of them overwrite the rows of the other one");
        assertEquals("1", idOf(cluster.bulks.get(0)), "the identifier of the document is the key of the row");
        assertEquals("1", idOf(cluster.bulks.get(1)), "the identifier of the document is the key of the row");
    }

    @Test
    @DisplayName("two tables that differ by an invalid character land in two indices")
    void twoTablesThatDifferByAnInvalidCharacter() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster)) {
            writer.write(List.of(record("demo", "my order", 1), record("demo", "my_order", 1)));
        }

        assertEquals(2, cluster.bulks.size(), "the two changes were not written");
        assertNotEquals(
                indexOf(cluster.bulks.get(0)),
                indexOf(cluster.bulks.get(1)),
                "the two tables share an index: the rows of one of them overwrite the rows of the other one");
    }

    @Test
    @DisplayName("a table whose name is already the name of an index keeps its index")
    void aTableThatKeepsItsIndex() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster)) {
            writer.write(List.of(record("demo", "t_order", 1)));
        }

        assertEquals(1, cluster.bulks.size(), "the change was not written");
        assertEquals("demo.t_order", indexOf(cluster.bulks.get(0)), "the index of the table changed");
    }

    @Test
    @DisplayName("a replay of a change lands on the same document")
    void aReplayLandsOnTheSameDocument() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster)) {
            writer.write(List.of(record("demo", "t_order", 1)));
            writer.write(List.of(record("demo", "t_order", 1)));
        }

        assertEquals(2, cluster.bulks.size(), "the two changes were not written");
        assertEquals(
                indexOf(cluster.bulks.get(0)), indexOf(cluster.bulks.get(1)), "the replay landed on another index");
        assertEquals(idOf(cluster.bulks.get(0)), idOf(cluster.bulks.get(1)), "the replay landed on another document");
    }

    @Test
    @DisplayName("two tables that land in the same index are refused")
    void twoTablesThatLandInTheSameIndexAreRefused() throws Exception {
        FakeCluster cluster = new FakeCluster();
        // The identity of the table is not in the name of the index: the two tables land in the
        // same one, and the landing has to refuse them.
        try (EsSinkWriter writer = writer(cluster, Map.of("index-disambiguation", "never"))) {
            NonRetryableException failure = assertThrows(
                    NonRetryableException.class,
                    () -> writer.write(List.of(record("demo", "T_Order", 1), record("demo", "t_order", 1))),
                    "the rows of the two tables were written to the same index");
            assertTrue(
                    failure.getMessage().contains("T_Order")
                            && failure.getMessage().contains("t_order"),
                    "the failure does not say which tables share the index: " + failure.getMessage());
            assertTrue(
                    failure.getMessage().contains("demo.t_order"),
                    "the failure does not say which index is shared: " + failure.getMessage());
            assertEquals(0, cluster.bulks.size(), "the rows were written to the index that is shared");
        }
    }

    @Test
    @DisplayName("two tables that land in the same index are refused when they do not share a batch")
    void twoTablesThatLandInTheSameIndexAreRefusedAcrossTheBatches() throws Exception {
        FakeCluster cluster = new FakeCluster();
        try (EsSinkWriter writer = writer(cluster, Map.of("index-disambiguation", "never"))) {
            writer.write(List.of(record("demo", "T_Order", 1)));
            assertThrows(
                    NonRetryableException.class,
                    () -> writer.write(List.of(record("demo", "t_order", 1))),
                    "the rows of the second table were written to the index of the first one");
            assertEquals(1, cluster.bulks.size(), "the rows of the second table were written");
        }
    }

    @Test
    @DisplayName("two tables that the operator puts in the same index are not refused")
    void twoTablesThatTheOperatorPutsInTheSameIndex() throws Exception {
        FakeCluster cluster = new FakeCluster();
        // The pattern of the index does not tell the two tables apart: the operator asked for
        // it, so the landing writes them.
        try (EsSinkWriter writer = writer(cluster, Map.of("index-pattern", "cdc"))) {
            writer.write(List.of(record("demo", "t_order", 1), record("other", "t_row", 2)));
        }

        assertEquals(1, cluster.bulks.size(), "the two changes were not written");
        assertEquals("cdc", indexOf(cluster.bulks.get(0)), "the changes were not written to the index of the operator");
    }

    /**
     * The name of the index of a bulk request.
     *
     * @param bulk the bulk request
     * @return the name of the index
     * @throws IOException when the request cannot be read
     */
    private static String indexOf(String bulk) throws IOException {
        String line = bulk.lines().findFirst().orElse("");
        return MAPPER.readTree(line).path("index").path("_index").asText();
    }

    /**
     * The identifier of the document of a bulk request.
     *
     * @param bulk the bulk request
     * @return the identifier
     * @throws IOException when the request cannot be read
     */
    private static String idOf(String bulk) throws IOException {
        String line = bulk.lines().findFirst().orElse("");
        return MAPPER.readTree(line).path("index").path("_id").asText();
    }

    /**
     * A cluster that keeps the mapping of the index in memory.
     *
     * <p>It records the bulks the landing sends.
     */
    private static final class FakeCluster implements EsCluster {

        /**
         * The mapping of every index, by the name of the index.
         */
        private final Map<String, ObjectNode> mappings = new LinkedHashMap<>();

        /**
         * The bulks that the landing sent.
         */
        private final List<String> bulks = new ArrayList<>();

        @Override
        public boolean exists(String index) {
            return mappings.containsKey(index);
        }

        @Override
        public JsonNode mapping(String index) {
            ObjectNode root = MAPPER.createObjectNode();
            root.putObject(index).set("mappings", mappings.getOrDefault(index, MAPPER.createObjectNode()));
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
        public void updateMapping(String index, String body) {
            // the mapping of the index is not updated by the tests of this class
        }

        @Override
        public List<EsBulkFailure> bulk(String body) {
            bulks.add(body);
            return List.of();
        }

        @Override
        public void close() {}
    }
}
