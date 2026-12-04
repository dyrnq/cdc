package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Tests of the mapping of an index, derived from the schema of the source.
 */
class EsMappingTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final TableSchemaInfo SCHEMA = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("note", ColumnSchema.TEXT, 0, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                    new ColumnSchema("payload", ColumnSchema.JSON, 0, 0, 0, 0, true, false, false),
                    new ColumnSchema("data", ColumnSchema.BLOB, 0, 0, 0, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false),
                    new ColumnSchema("created_time", ColumnSchema.TIME, 0, 0, 0, 3, true, false, false)),
            List.of("id"));

    private static JsonNode properties(String body) throws Exception {
        return MAPPER.readTree(body).path("mappings").path("properties");
    }

    private static String mapping(TableSchemaInfo schema) {
        return EsMapping.of(schema, false, EsDecimal.SCALED_FLOAT);
    }

    @Test
    @DisplayName("the types of MySQL become the types of Elasticsearch")
    void theTypes() throws Exception {
        JsonNode properties = properties(mapping(SCHEMA));
        assertEquals("long", properties.path("id").path("type").asText());
        assertEquals("keyword", properties.path("name").path("type").asText());
        assertEquals("text", properties.path("note").path("type").asText());
        assertEquals("scaled_float", properties.path("amount").path("type").asText());
        assertEquals("object", properties.path("payload").path("type").asText());
        assertEquals("binary", properties.path("data").path("type").asText());
        assertEquals("date", properties.path("created_at").path("type").asText());
        assertEquals("long", properties.path("created_time").path("type").asText());
    }

    @Test
    @DisplayName("a decimal is a scaled float of the scale of the column")
    void theScaleOfADecimal() throws Exception {
        JsonNode properties = properties(mapping(SCHEMA));
        assertEquals(100d, properties.path("amount").path("scaling_factor").asDouble());

        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 20, 4, 0, true, false, false)), List.of());
        JsonNode other = properties(mapping(schema));
        assertEquals("scaled_float", other.path("amount").path("type").asText());
        assertEquals(10000d, other.path("amount").path("scaling_factor").asDouble());
    }

    @Test
    @DisplayName("a big integer that is not signed is an unsigned long")
    void anUnsignedBigInteger() throws Exception {
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, true)), List.of());
        JsonNode properties = properties(mapping(schema));
        assertEquals("unsigned_long", properties.path("id").path("type").asText());
    }

    @Test
    @DisplayName("a decimal can be carried by the text of its digits")
    void aDecimalAsText() throws Exception {
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 30, 10, 0, true, false, false)), List.of());
        JsonNode properties = properties(EsMapping.of(schema, false, EsDecimal.STRING));
        assertEquals("keyword", properties.path("amount").path("type").asText());
        assertFalse(properties.path("amount").has("scaling_factor"));
    }

    @Test
    @DisplayName("the metadata is stored, but it is not indexed")
    void theMetadata() throws Exception {
        JsonNode properties = properties(EsMapping.of(SCHEMA, true, EsDecimal.SCALED_FLOAT));
        assertEquals("object", properties.path("__cdc").path("type").asText());
        assertFalse(properties.path("__cdc").path("enabled").asBoolean(true));
    }

    @Test
    @DisplayName("the metadata is left out when it is not wanted")
    void noMetadata() throws Exception {
        JsonNode properties = properties(mapping(SCHEMA));
        assertFalse(properties.has("__cdc"));
    }

    @Test
    @DisplayName("a message without a schema gets a mapping without any property")
    void noSchema() throws Exception {
        JsonNode properties = properties(mapping(null));
        assertEquals(0, properties.size());
    }

    @Test
    @DisplayName("the names of the columns are known")
    void theNamesOfTheColumns() {
        assertEquals(8, EsMapping.columns(SCHEMA).size());
        assertEquals("id", EsMapping.columns(SCHEMA).get(0));
        assertTrue(EsMapping.columns(null).isEmpty());
    }

    @Test
    @DisplayName("the fields of an index are read from its mapping")
    void theFieldsOfAnIndex() throws Exception {
        String body = MAPPER.writeValueAsString(java.util.Map.of(
                "demo.t_order",
                java.util.Map.of(
                        "mappings",
                        java.util.Map.of(
                                "properties",
                                java.util.Map.of(
                                        "id", java.util.Map.of("type", "unsigned_long"),
                                        "amount", java.util.Map.of("type", "scaled_float", "scaling_factor", 100.0),
                                        "name", java.util.Map.of("type", "keyword"))))));
        Map<String, EsField> fields = EsMapping.fieldsOf(MAPPER.readTree(body));

        assertEquals(3, fields.size());
        assertEquals("unsigned_long", fields.get("id").type());
        assertEquals("scaled_float", fields.get("amount").type());
        assertEquals(0, fields.get("amount").scalingFactor().compareTo(java.math.BigDecimal.valueOf(100)));
        assertTrue(fields.get("name").isText());
    }

    @Test
    @DisplayName("a mapping that is not there has no field")
    void noMapping() {
        assertTrue(EsMapping.fieldsOf(null).isEmpty());
        assertTrue(EsMapping.fieldsOf(MAPPER.createObjectNode()).isEmpty());
    }

    @Test
    @DisplayName("a column that the cluster maps by itself is a floating point number when it is a decimal")
    void theFieldOfAColumnTheClusterMaps() {
        ColumnSchema decimal = new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false);
        assertEquals("double", EsMapping.dynamicField(decimal).type());
        assertEquals(
                "long",
                EsMapping.dynamicField(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false))
                        .type());
        assertEquals(
                "unsigned_long",
                EsMapping.dynamicField(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, true))
                        .type());
    }

    @Test
    @DisplayName("the fields of a schema are the fields of the mapping")
    void theFieldsOfASchema() {
        Map<String, EsField> fields = EsMapping.fields(SCHEMA, EsDecimal.SCALED_FLOAT);
        assertEquals(8, fields.size());
        assertEquals("long", fields.get("id").type());
        assertEquals("scaled_float", fields.get("amount").type());
        assertTrue(EsMapping.fields(null, EsDecimal.SCALED_FLOAT).isEmpty());
    }
}
