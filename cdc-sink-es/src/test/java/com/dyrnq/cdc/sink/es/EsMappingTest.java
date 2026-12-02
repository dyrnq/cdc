package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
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

    @Test
    @DisplayName("the types of MySQL become the types of Elasticsearch")
    void theTypes() throws Exception {
        JsonNode properties = properties(EsMapping.of(SCHEMA, false));
        assertEquals("long", properties.path("id").path("type").asText());
        assertEquals("keyword", properties.path("name").path("type").asText());
        assertEquals("text", properties.path("note").path("type").asText());
        assertEquals("double", properties.path("amount").path("type").asText());
        assertEquals("object", properties.path("payload").path("type").asText());
        assertEquals("binary", properties.path("data").path("type").asText());
        assertEquals("date", properties.path("created_at").path("type").asText());
        assertEquals("long", properties.path("created_time").path("type").asText());
    }

    @Test
    @DisplayName("the metadata is stored, but it is not indexed")
    void theMetadata() throws Exception {
        JsonNode properties = properties(EsMapping.of(SCHEMA, true));
        assertEquals("object", properties.path("__cdc").path("type").asText());
        assertFalse(properties.path("__cdc").path("enabled").asBoolean(true));
    }

    @Test
    @DisplayName("the metadata is left out when it is not wanted")
    void noMetadata() throws Exception {
        JsonNode properties = properties(EsMapping.of(SCHEMA, false));
        assertFalse(properties.has("__cdc"));
    }

    @Test
    @DisplayName("a message without a schema gets a mapping without any property")
    void noSchema() throws Exception {
        JsonNode properties = properties(EsMapping.of(null, false));
        assertEquals(0, properties.size());
    }

    @Test
    @DisplayName("the names of the columns are known")
    void theNamesOfTheColumns() {
        assertEquals(8, EsMapping.columns(SCHEMA).size());
        assertEquals("id", EsMapping.columns(SCHEMA).get(0));
        assertTrue(EsMapping.columns(null).isEmpty());
    }
}
