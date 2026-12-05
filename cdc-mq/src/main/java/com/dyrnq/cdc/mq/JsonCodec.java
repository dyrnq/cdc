package com.dyrnq.cdc.mq;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.MessageBody;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.RowConstants;
import com.dyrnq.cdc.model.TopicNaming;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Message encoder/decoder.
 *
 * <p>Produces the body of the wire contract:
 * <pre>{@code {"op":2,"row":{"id":1,"order_no":"A001","__cdc_f_ts":1700000000000}}}</pre>
 *
 * <p>Jackson's tree model is used instead of serializing the POJO directly, so that the
 * following can be controlled precisely:
 * <ul>
 *     <li>the key order ({@code op} comes first, {@code row} second; inside a row the
 *         column order equals the table column order, with {@code __cdc_f_ts} last);</li>
 *     <li>{@code BigDecimal} is written as an exact decimal, scientific notation is forbidden
 *         (requires {@code JsonNodeFactory.withExactBigDecimals(true)} +
 *          {@code JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN}).</li>
 * </ul>
 */
public class JsonCodec {

    private final ObjectMapper mapper;

    private final SchemaCodec schemaCodec = new SchemaCodec();

    public JsonCodec() {
        this.mapper = JsonMapper.builder()
                .nodeFactory(JsonNodeFactory.withExactBigDecimals(true))
                .enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN)
                // Always deserialize decimals as BigDecimal to avoid precision loss on the sink side
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .build();
    }

    /**
     * Serialize the body into UTF-8 JSON bytes.
     *
     * @param body the message body
     * @return the JSON bytes
     * @throws IOException if the serialization fails
     */
    public byte[] encode(MessageBody body) throws IOException {
        ObjectNode root = mapper.createObjectNode();
        root.put("op", body.getOp());
        root.set("row", rowNode(body.getRow()));
        if (body.getBefore() != null) {
            // The image before the change: it tells the sink which row the change replaces, so
            // that a row whose identity changed is removed instead of being duplicated.
            root.set("before", rowNode(body.getBefore()));
        }
        if (body.getBeforeKey() != null) {
            root.put("before_key", body.getBeforeKey());
        }
        return mapper.writeValueAsBytes(root);
    }

    /**
     * Parse the body.
     *
     * @param bytes the JSON bytes
     * @return the message body
     * @throws IOException if the parsing fails
     */
    public MessageBody decode(byte[] bytes) throws IOException {
        JsonNode root = mapper.readTree(bytes);
        JsonNode opNode = root.get("op");
        JsonNode rowNode = root.get("row");
        if (opNode == null) {
            throw new IOException("illegal cdc message body: missing 'op'");
        }
        Map<String, Object> row = rowNode == null || rowNode.isNull()
                ? new LinkedHashMap<>()
                : mapper.convertValue(rowNode, new TypeReference<LinkedHashMap<String, Object>>() {});
        JsonNode beforeNode = root.get("before");
        Map<String, Object> before = beforeNode == null || beforeNode.isNull()
                ? null
                : mapper.convertValue(beforeNode, new TypeReference<LinkedHashMap<String, Object>>() {});
        JsonNode beforeKeyNode = root.get("before_key");
        String beforeKey = beforeKeyNode == null || beforeKeyNode.isNull() ? null : beforeKeyNode.asText();
        return new MessageBody((byte) opNode.asInt(), row, before, beforeKey);
    }

    /**
     * Assemble a record produced by the capture kernel into one complete MQ message
     * (value + headers).
     *
     * @param record the change record
     * @param env    the environment, it decides the topic naming
     * @return the MQ message
     * @throws IOException if the serialization fails
     */
    public MqMessage encode(CdcRecord record, Env env) throws IOException {
        Map<String, Object> row = new LinkedHashMap<>();
        if (record.getRow() != null) {
            row.putAll(record.getRow());
        }
        // The timestamp of the materialization is the last key of the row. It has a technical
        // name, so that it never takes the place of a column of the source: a column of the
        // source can be named f_ts, and its value is the value of the source.
        if (!row.containsKey(RowConstants.SYNC_TS)) {
            row.put(RowConstants.SYNC_TS, System.currentTimeMillis());
        }

        MessageBody body = new MessageBody(record.getOp().code(), row, record.getBefore(), record.getBeforeKey());

        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, nullSafe(record.getDb()));
        headers.put(CdcHeaders.TABLE, nullSafe(record.getTable()));
        headers.put(CdcHeaders.OP, String.valueOf(record.getOp().code()));
        headers.put(CdcHeaders.OFFSET, encodeOffset(record.getOffset()));
        headers.put(CdcHeaders.GTID, nullSafe(record.getGtid()));
        headers.put(CdcHeaders.TS, String.valueOf(record.getTs()));
        if (record.getDdl() != null) {
            headers.put(CdcHeaders.DDL, record.getDdl());
        }
        // The schema of the table: the body only carries the values of the row, so without it a
        // sink cannot tell a date from a text and cannot address a row by the names of its
        // primary key columns. A DDL has no row, so it carries no schema.
        if (!record.isDdl()) {
            String schema = schemaCodec.encode(record.getSchema());
            if (schema != null) {
                headers.put(CdcHeaders.SCHEMA, schema);
            }
        }

        return new MqMessage(topicOf(record, env), record.getKey(), encode(body), headers);
    }

    /**
     * The codec of the {@code cdc.schema} header.
     *
     * @return the schema codec
     */
    public SchemaCodec schemaCodec() {
        return schemaCodec;
    }

    /**
     * Compute the topic a record should be delivered to.
     *
     * <p>Table level changes go to {@code flink.<db>.<table>}; database level DDL
     * ({@code CREATE DATABASE} and the like, which has no target table) goes to
     * {@code flink.<db>.ddl}, so that it never gets mixed into the data stream of some table.
     *
     * @param record the change record
     * @param env    the environment
     * @return the topic name
     */
    public String topicOf(CdcRecord record, Env env) {
        if (record.getOp() == OpType.DDL
                && (record.getTable() == null || record.getTable().isEmpty())) {
            return TopicNaming.ddlTopic(env, record.getDb());
        }
        return TopicNaming.topic(env, record.getDb(), record.getTable());
    }

    /**
     * Serialize into an MQ message, but without injecting any header (handy for testing
     * and reuse).
     *
     * @param record the change record
     * @return the MQ message
     * @throws IOException if the serialization fails
     */
    public MqMessage encode(CdcRecord record) throws IOException {
        return encode(record, Env.PROD);
    }

    /**
     * Serialize the offset into the JSON string carried by the header.
     *
     * @param offset the offset
     * @return the JSON string
     */
    public String encodeOffset(BinlogOffset offset) {
        if (offset == null) {
            return "{}";
        }
        ObjectNode node = mapper.createObjectNode();
        if (offset.getFile() != null) {
            node.put("file", offset.getFile());
        }
        node.put("position", offset.getPosition());
        if (offset.getGtid() != null && !offset.getGtid().isEmpty()) {
            node.put("gtid", offset.getGtid());
        }
        node.put("eventTs", offset.getEventTs());
        return node.toString();
    }

    private ObjectNode rowNode(Map<String, Object> row) {
        ObjectNode node = mapper.createObjectNode();
        if (row == null) {
            return node;
        }
        for (Map.Entry<String, Object> e : row.entrySet()) {
            Object v = e.getValue();
            if (v == null) {
                node.put(e.getKey(), (JsonNode) null);
            } else {
                node.set(e.getKey(), mapper.valueToTree(v));
            }
        }
        return node;
    }

    private static String nullSafe(String s) {
        return s == null ? "" : s;
    }

    /**
     * Resolve the change type from the message body, {@code null} is returned for an
     * unknown value.
     *
     * @param body the message body
     * @return the change type
     */
    public static OpType opTypeOf(MessageBody body) {
        return OpType.fromCode(body.getOp());
    }

    /**
     * Render the row data into a JSON string (used for logging and troubleshooting).
     *
     * <p>It uses the same mapper as {@link #encode(MessageBody)}, so {@code BigDecimal} is
     * likewise an exact decimal and never uses scientific notation.
     *
     * @param row the row data
     * @return the JSON string
     */
    public String encodeRow(Map<String, Object> row) {
        if (row == null || row.isEmpty()) {
            return "{}";
        }
        try {
            return mapper.writeValueAsString(rowNode(row));
        } catch (Exception e) {
            return String.valueOf(row);
        }
    }
}
