package com.dyrnq.cdc.mq;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The codec of the {@code cdc.schema} header.
 *
 * <p>The header carries the schema of the table of the change - the columns with their types and
 * the primary key - because the body only carries the values of a row and the values alone cannot
 * tell a date from a text, nor which column is the primary key:
 *
 * <pre>{@code
 * {"columns":[{"name":"id","type":"BIGINT","nullable":false,"primaryKey":true},
 *             {"name":"amount","type":"DECIMAL","precision":10,"scale":2,"nullable":true}],
 *  "primaryKeys":["id"]}
 * }</pre>
 *
 * <p>Both sides cache: the capture serializes the schema of a table only once (as long as the
 * schema does not change), the sink parses a header only once (the same header string always
 * means the same schema).
 */
public class SchemaCodec {

    /**
     * The maximum number of entries kept in each of the caches; when it is exceeded the cache is
     * dropped (the schemas of the tables are few, so this is a safety net and not a policy).
     */
    private static final int CACHE_LIMIT = 2048;

    private final ObjectMapper mapper;

    /**
     * The serialized form of a schema, keyed by the schema itself.
     */
    private final Map<TableSchemaInfo, String> encoded = new ConcurrentHashMap<>();

    /**
     * The parsed form of a schema, keyed by the header string.
     */
    private final Map<String, TableSchemaInfo> decoded = new ConcurrentHashMap<>();

    public SchemaCodec() {
        this.mapper = new ObjectMapper();
    }

    /**
     * Serializes a schema into the value of the {@code cdc.schema} header.
     *
     * @param schema the schema of the table
     * @return the JSON string, {@code null} when there is no schema
     */
    public String encode(TableSchemaInfo schema) {
        if (schema == null || schema.isEmpty()) {
            return null;
        }
        String cached = encoded.get(schema);
        if (cached != null) {
            return cached;
        }
        String json = write(schema);
        if (encoded.size() >= CACHE_LIMIT) {
            encoded.clear();
        }
        encoded.put(schema, json);
        return json;
    }

    /**
     * Parses the value of the {@code cdc.schema} header.
     *
     * @param json the JSON string, may be {@code null}
     * @return the schema of the table, {@code null} when there is no schema or it is broken
     */
    public TableSchemaInfo decode(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        TableSchemaInfo cached = decoded.get(json);
        if (cached != null) {
            return cached;
        }
        TableSchemaInfo schema = read(json);
        if (schema == null) {
            return null;
        }
        if (decoded.size() >= CACHE_LIMIT) {
            decoded.clear();
        }
        decoded.put(json, schema);
        return schema;
    }

    /**
     * Writes the schema as JSON.
     *
     * @param schema the schema of the table
     * @return the JSON string
     */
    private String write(TableSchemaInfo schema) {
        ObjectNode root = mapper.createObjectNode();
        ArrayNode columns = root.putArray("columns");
        for (ColumnSchema column : schema.columns()) {
            ObjectNode node = columns.addObject();
            node.put("name", column.name());
            node.put("type", column.type());
            if (column.length() > 0) {
                node.put("length", column.length());
            }
            if (column.precision() > 0) {
                node.put("precision", column.precision());
            }
            if (column.scale() > 0) {
                node.put("scale", column.scale());
            }
            if (column.fsp() > 0) {
                node.put("fsp", column.fsp());
            }
            node.put("nullable", column.nullable());
            if (column.primaryKey()) {
                node.put("primaryKey", true);
            }
            if (column.unsigned()) {
                node.put("unsigned", true);
            }
        }
        ArrayNode primaryKeys = root.putArray("primaryKeys");
        for (String primaryKey : schema.primaryKeys()) {
            primaryKeys.add(primaryKey);
        }
        return root.toString();
    }

    /**
     * Reads the schema out of its JSON form.
     *
     * @param json the JSON string
     * @return the schema of the table, {@code null} when the JSON is broken
     */
    private TableSchemaInfo read(String json) {
        try {
            JsonNode root = mapper.readTree(json);
            if (root == null || !root.isObject()) {
                return null;
            }
            List<ColumnSchema> columns = new ArrayList<>();
            JsonNode columnNodes = root.get("columns");
            if (columnNodes != null && columnNodes.isArray()) {
                for (JsonNode node : columnNodes) {
                    columns.add(readColumn(node));
                }
            }
            List<String> primaryKeys = new ArrayList<>();
            JsonNode primaryKeyNodes = root.get("primaryKeys");
            if (primaryKeyNodes != null && primaryKeyNodes.isArray()) {
                for (JsonNode node : primaryKeyNodes) {
                    primaryKeys.add(node.asText());
                }
            }
            return new TableSchemaInfo(columns, primaryKeys);
        } catch (IOException e) {
            return null;
        }
    }

    /**
     * Reads one column out of its JSON form.
     *
     * @param node the JSON node of the column
     * @return the schema of the column
     */
    private ColumnSchema readColumn(JsonNode node) {
        return new ColumnSchema(
                text(node, "name"),
                text(node, "type"),
                number(node, "length"),
                number(node, "precision"),
                number(node, "scale"),
                number(node, "fsp"),
                node.path("nullable").asBoolean(true),
                node.path("primaryKey").asBoolean(false),
                node.path("unsigned").asBoolean(false));
    }

    /**
     * @param node  the JSON node
     * @param field the field name
     * @return the text of the field, an empty string when it is missing
     */
    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? "" : value.asText();
    }

    /**
     * @param node  the JSON node
     * @param field the field name
     * @return the number of the field, 0 when it is missing
     */
    private static int number(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? 0 : value.asInt();
    }
}
