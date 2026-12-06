package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SinkWriter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Tests of the Elasticsearch landing against a real cluster.
 *
 * <p>They need an Elasticsearch on 127.0.0.1:9200; when it is unavailable the tests are
 * skipped. They write the values that the numbers of a source carry and read them back: the
 * digits of a value have to be the digits the source had.
 */
class EsSinkIntegrationTest {

    private static final String HOST = "http://127.0.0.1:9200";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final HttpClient CLIENT =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    /**
     * The schema of the table of the test: an unsigned big integer and a decimal.
     */
    private static final TableSchemaInfo SCHEMA = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, true),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 20, 4, 0, true, false, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
            List.of("id"));

    /**
     * The schema of a table without a primary key: the identity of a row is then its content.
     */
    private static final TableSchemaInfo NO_KEY_SCHEMA = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("a", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("b", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false)),
            List.of());

    private static String index;

    private static boolean available;

    @BeforeAll
    static void setUp() {
        available = reachable();
        // an index of its own, so that the test does not touch the indices of a running capture
        index = "cdc-test-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @AfterAll
    static void tearDown() {
        if (available) {
            try {
                request("DELETE", "/" + index, null);
            } catch (Exception e) {
                // the index is dropped when it is there, nothing else matters here
            }
        }
    }

    private static boolean reachable() {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", 9200), 2000);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static SinkWriter writer() throws Exception {
        return writer(index);
    }

    private static SinkWriter writer(String indexName) throws Exception {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("hosts", HOST);
        options.put("index-pattern", indexName);
        return new EsSinkWriter(new SinkContext("es", "cdc-test", List.of(), "flink.*", SpiOptions.of(options)));
    }

    private static SinkRecord record(Map<String, Object> row) {
        return record(row, SCHEMA);
    }

    /**
     * A change of a table, with the schema that the change carries.
     *
     * @param row    the row of the change
     * @param schema the schema of the table of the change
     * @return the change
     */
    private static SinkRecord record(Map<String, Object> row, TableSchemaInfo schema) {
        // the identifier of the document is the key of the message: it is the id of the row
        return new SinkRecord(
                "flink.demo.t_order",
                String.valueOf(row.get("id")),
                OpType.INSERT,
                "demo",
                "t_order",
                "",
                1700000000000L,
                row,
                schema);
    }

    /**
     * A change of a table without a primary key: the message carries no key, so the identity of
     * the row is its content.
     *
     * @param row the row
     * @return the change
     */
    private static SinkRecord noKeyRecord(Map<String, Object> row) {
        return new SinkRecord(
                "flink.demo.t_row", "", OpType.INSERT, "demo", "t_row", "", 1700000000000L, row, NO_KEY_SCHEMA);
    }

    private static Map<String, Object> row(Object id, Object amount) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("amount", amount);
        row.put("name", "first");
        return row;
    }

    private static String request(String method, String path, String body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(HOST + path))
                .timeout(Duration.ofSeconds(30))
                .method(
                        method,
                        body == null
                                ? HttpRequest.BodyPublishers.noBody()
                                : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (body != null) {
            builder.header("Content-Type", "application/json");
        }
        HttpResponse<String> response = CLIENT.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        return response.body();
    }

    /**
     * The values of the documents of the index, as the cluster reads them (the doc values).
     *
     * @return the values, by the id of the document
     */
    private static Map<String, JsonNode> values() throws Exception {
        request("POST", "/" + index + "/_refresh", null);
        String body = request(
                "POST",
                "/" + index + "/_search",
                "{\"query\":{\"match_all\":{}},\"fields\":[\"id\",\"amount\",\"name\"],\"size\":100}");
        Map<String, JsonNode> values = new LinkedHashMap<>();
        for (JsonNode hit : MAPPER.readTree(body).path("hits").path("hits")) {
            JsonNode fields = hit.path("fields");
            Map<String, Object> row = new LinkedHashMap<>();
            fields.fieldNames().forEachRemaining(name -> {
                JsonNode value = fields.path(name);
                row.put(name, value.isArray() && value.size() > 0 ? value.get(0) : value);
            });
            values.put(hit.path("_id").asText(), MAPPER.valueToTree(row));
        }
        return values;
    }

    @Test
    @DisplayName("the biggest unsigned integer is written and read back as it is")
    void theBiggestUnsignedInteger() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        try (SinkWriter writer = writer()) {
            writer.write(List.of(record(
                    row(new java.math.BigInteger("18446744073709551615"), new java.math.BigDecimal("10.5000")))));
        }

        JsonNode value = values().get("18446744073709551615");
        assertEquals("18446744073709551615", value.path("id").asText());
        assertEquals(10.5d, value.path("amount").asDouble());
    }

    @Test
    @DisplayName("a decimal that a floating point number cannot carry is refused")
    void aDecimalThatIsTooBig() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        try (SinkWriter writer = writer()) {
            SinkRecord record = record(row(2L, new java.math.BigDecimal("12345678901234567890.1234")));
            assertThrows(NonRetryableException.class, () -> writer.write(List.of(record)));
        }
    }

    @Test
    @DisplayName("a decimal that fits in the scale of the field is written as it is")
    void aDecimalThatFits() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        try (SinkWriter writer = writer()) {
            writer.write(List.of(record(row(3L, new java.math.BigDecimal("12345678901.2345")))));
        }

        JsonNode value = values().get("3");
        assertEquals(12345678901.2345d, value.path("amount").asDouble(), 0.0001d);
    }

    @Test
    @DisplayName("the mapping of the index carries the values")
    void theMappingOfTheIndex() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        try (SinkWriter writer = writer()) {
            writer.write(List.of(record(row(4L, new java.math.BigDecimal("10.5000")))));
        }

        String body = request("GET", "/" + index + "/_mapping", null);
        JsonNode properties = MAPPER.readTree(body).path(index).path("mappings").path("properties");
        assertEquals("unsigned_long", properties.path("id").path("type").asText());
        assertEquals("scaled_float", properties.path("amount").path("type").asText());
        assertEquals(10000d, properties.path("amount").path("scaling_factor").asDouble());
        assertTrue(properties.path("name").path("type").asText().equals("keyword"));
    }

    @Test
    @DisplayName("a document that the cluster refuses is a permanent failure")
    void aDocumentThatTheClusterRefuses() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        // The landing cannot check the value of a date (the mapping of the index does not say
        // which format the dates have): the cluster refuses the document, and the refusal is
        // permanent. The change must be refused with the change it belongs to, so that the
        // policy of the landing of the sink applies.
        Map<String, Object> row = row(5L, new java.math.BigDecimal("10.5000"));
        row.put("created_at", "not a date");
        SinkRecord record = record(row);
        try (SinkWriter writer = writer()) {
            NonRetryableException failure =
                    assertThrows(NonRetryableException.class, () -> writer.write(List.of(record)));
            assertSame(record, failure.record(), "the failure does not carry the change that failed");
            assertTrue(
                    failure.getMessage().contains("created_at"),
                    "the failure does not say which field is broken: " + failure.getMessage());
        }
    }

    @Test
    @DisplayName("a column that the source gained is added to the mapping of the index")
    void aColumnThatTheSourceGained() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        // The table gains a column of a high precision: the mapping of the index has to follow
        // the source, or the cluster maps the column by itself (a decimal becomes a floating
        // point number) and the digits of the value are lost without anybody noticing.
        String other = "cdc-schema-" + UUID.randomUUID().toString().substring(0, 8);
        TableSchemaInfo onlyId = new TableSchemaInfo(
                List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false)), List.of("id"));
        TableSchemaInfo withAmount = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 30, 4, 0, true, false, false)),
                List.of("id"));
        try {
            try (SinkWriter writer = writer(other)) {
                // the index is created with the schema of the source: it has the id only
                writer.write(List.of(record(Map.of("id", 1L), onlyId)));

                SinkRecord second = record(
                        Map.of("id", 2L, "amount", new java.math.BigDecimal("12345678901234567890.1234")), withAmount);
                assertThrows(
                        NonRetryableException.class,
                        () -> writer.write(List.of(second)),
                        "the value that the field cannot carry was written");
            }

            String body = request("GET", "/" + other + "/_mapping", null);
            JsonNode properties =
                    MAPPER.readTree(body).path(other).path("mappings").path("properties");
            assertEquals(
                    "scaled_float",
                    properties.path("amount").path("type").asText(),
                    "the column that the source gained is not in the mapping of the index: " + body);
            assertEquals(
                    10000d, properties.path("amount").path("scaling_factor").asDouble(), 0.0001d);
        } finally {
            try {
                request("DELETE", "/" + other, null);
            } catch (Exception e) {
                // the index is dropped when it is there, nothing else matters here
            }
        }
    }

    @Test
    @DisplayName("two rows whose content has the same text are two documents")
    void twoRowsThatHaveTheSameText() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        // The two rows have the same text when the name and the value of a column are joined
        // with a "=" and a newline: the row {a = "1\nb=2"} and the row {a = "1", b = "2"} give
        // the same text, so the identifier that was the digest of that text was the same one
        // and the second row overwrote the first one.
        String other = "cdc-nokey-" + UUID.randomUUID().toString().substring(0, 8);
        try {
            try (SinkWriter writer = writer(other)) {
                writer.write(List.of(noKeyRecord(Map.of("a", "1\nb=2")), noKeyRecord(Map.of("a", "1", "b", "2"))));
            }

            request("POST", "/" + other + "/_refresh", null);
            String body = request("POST", "/" + other + "/_search", "{\"query\":{\"match_all\":{}},\"size\":100}");
            JsonNode hits = MAPPER.readTree(body).path("hits").path("hits");
            assertEquals(2, hits.size(), "the two rows share one document: " + body);
        } finally {
            try {
                request("DELETE", "/" + other, null);
            } catch (Exception e) {
                // the index is dropped when it is there, nothing else matters here
            }
        }
    }

    @Test
    @DisplayName("the document of the previous version of the identifier is removed")
    void theDocumentOfThePreviousVersion() throws Exception {
        Assumptions.assumeTrue(available, "no Elasticsearch on 127.0.0.1:9200");
        // The document that the previous (ambiguous) version of the identifier wrote has to go
        // away when the row is written again: the old document and the new one of a row must
        // not stay next to each other.
        String other = "cdc-nokey-" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, Object> row = Map.of("a", "1", "b", "2");
        try {
            String legacyId = EsDocuments.legacyDigest(row);
            request("PUT", "/" + other + "/_doc/" + legacyId, "{\"a\":\"1\",\"b\":\"2\"}");

            try (SinkWriter writer = writer(other)) {
                writer.write(List.of(noKeyRecord(row)));
            }

            request("POST", "/" + other + "/_refresh", null);
            String body = request("POST", "/" + other + "/_search", "{\"query\":{\"match_all\":{}},\"size\":100}");
            JsonNode hits = MAPPER.readTree(body).path("hits").path("hits");
            assertEquals(1, hits.size(), "the document of the previous version is still there: " + body);
            assertEquals(
                    EsDocuments.digest(row),
                    hits.get(0).path("_id").asText(),
                    "the row did not move to its new identifier: " + body);
        } finally {
            try {
                request("DELETE", "/" + other, null);
            } catch (Exception e) {
                // the index is dropped when it is there, nothing else matters here
            }
        }
    }
}
