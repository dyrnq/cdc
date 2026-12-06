package com.dyrnq.cdc.sink.es;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.KeyEncoder;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.RowConstants;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.model.json.JsonDocuments;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The documents of the changes, and the bulk request that carries them.
 *
 * <p>The body of a message only carries the values of a row, rendered by the rules of the
 * capture: a date is a string, a binary value is a base64 string, a decimal is an exact
 * decimal. The <b>schema</b> of the source (the header {@code cdc.schema}) says how the value
 * has to be read, so that the document holds the value itself and not its text.
 *
 * <p>The identifier of a document is the key of the message: the encoded values of the primary
 * key. It is the identifier of the row, so writing the same message twice lands on the same
 * document (the landing is idempotent, as the at-least-once semantics of the sink require).
 *
 * <p>A capture that builds no keys ({@code key-strategy=NONE}) publishes no key: the identifier
 * of the document is then the digest of the content of the row. The content is encoded in an
 * unambiguous way before it is digested (the name, the type and the length of every column), so
 * two different rows never share a document. The identity of a row is its content, so a row
 * that changes its content changes its identifier, and the document of the old content is
 * removed before the new one is written (see {@link #oldIdOf(SinkRecord)}).
 *
 * <p>The documents that the previous (ambiguous) encoding of the content wrote are removed as
 * well: the row moves to its new identifier, and the document of the old identifier must not
 * stay next to the new one.
 *
 * <p><b>The numbers are not rounded</b>: a big integer and a decimal are written as they are,
 * with every digit of them (the tree of the JSON is built with the exact decimals, see
 * {@link JsonNodeFactory#withExactBigDecimals(boolean)}). What the cluster keeps of them is
 * decided by the type of the field, and the landing refuses a value that the type cannot carry
 * (see {@link EsField}).
 */
public final class EsDocuments {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * The nodes of the documents: the decimals are written exactly, they are never turned into
     * a floating point number on the way.
     */
    private static final JsonNodeFactory NODES = JsonNodeFactory.withExactBigDecimals(true);

    private EsDocuments() {}

    /**
     * The identifier of the document of a change.
     *
     * <p>It is the key of the message. A message without a key (a table without a primary key
     * and a capture that does not build one) gets the digest of the row, so that the same row
     * always lands on the same document.
     *
     * @param record the change
     * @return the identifier of the document
     */
    public static String idOf(SinkRecord record) {
        if (record.key() != null && !record.key().isEmpty()) {
            return record.key();
        }
        return digest(record.row());
    }

    /**
     * The digest of the content of a row.
     *
     * <p>The content is encoded before it is digested, and the encoding is <b>unambiguous</b>:
     * every column is written with its name, its type and its length, so that the reader knows
     * where the next column starts. A plain join of the names and the values cannot do that:
     * the row {@code {a = "1\nb=2"}} and the row {@code {a = "1", b = "2"}} give the same text,
     * and their documents would be the same one: the second row would overwrite the first one.
     *
     * <p>The timestamp of the materialization ({@code __cdc_f_ts}) is <b>not</b> part of the
     * content: it is the moment the message was published, and it is different on every message.
     * The identity of a row has to be the same for every message of that row, otherwise every
     * message of a row would land on a document of its own, and the document that an update
     * replaces could never be found.
     *
     * @param row the row
     * @return the digest, as a hexadecimal text
     */
    public static String digest(Map<String, Object> row) {
        return sha256(KeyEncoder.encode(parts(row)));
    }

    /**
     * The parts of the encoding of the content of a row: the name and the value of every
     * column, in the order of the names.
     *
     * @param row the row
     * @return the parts of the encoding
     */
    private static List<Object> parts(Map<String, Object> row) {
        List<Object> parts = new ArrayList<>();
        row.entrySet().stream()
                .filter(entry -> !RowConstants.SYNC_TS.equals(entry.getKey()))
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    parts.add(entry.getKey());
                    parts.add(entry.getValue());
                });
        return parts;
    }

    /**
     * The digest of the content of a row, with the encoding of the version before.
     *
     * <p>That encoding was ambiguous: the name and the value of a column were joined with a
     * {@code =} and a newline, without any escape, so two different rows could have the same
     * digest and the same document. The documents that were indexed with it are removed when
     * the row is written again, so that the old and the new document of a row do not stay next
     * to each other (see {@link #removals(SinkRecord, String)}).
     *
     * @param row the row
     * @return the digest of the version before, as a hexadecimal text
     */
    static String legacyDigest(Map<String, Object> row) {
        StringBuilder sb = new StringBuilder();
        row.entrySet().stream()
                .filter(entry -> !RowConstants.SYNC_TS.equals(entry.getKey()))
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> sb.append(entry.getKey())
                        .append('=')
                        .append(entry.getValue())
                        .append('\n'));
        try {
            byte[] hash =
                    MessageDigest.getInstance("SHA-1").digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            StringBuilder out = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                out.append(Character.forDigit((b >> 4) & 0xF, 16));
                out.append(Character.forDigit(b & 0xF, 16));
            }
            return out.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-1 is part of every runtime
            throw new IllegalStateException("The digest of the row cannot be computed", e);
        }
    }

    /**
     * The digest of a text, with SHA-256.
     *
     * @param text the text
     * @return the digest, as a hexadecimal text
     */
    private static String sha256(String text) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder out = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                out.append(Character.forDigit((b >> 4) & 0xF, 16));
                out.append(Character.forDigit(b & 0xF, 16));
            }
            return out.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is part of every runtime
            throw new IllegalStateException("The digest of the row cannot be computed", e);
        }
    }

    /**
     * The identifier of the document of the row before a change.
     *
     * <p>It is the key of that row, the same way the identifier of the document is the key of
     * the row. It is {@code null} when it is not known (the capture did not publish the image
     * before the change, or it does not carry the columns the key is made of).
     *
     * <p><b>A capture that builds no keys</b> ({@code key-strategy=NONE}) publishes no key at
     * all: the identity of a row is then its content, and the identity of the row before the
     * change is the digest of the image before the change — the same way the identity of the row
     * after the change is the digest of the image after it. The image before the change has to
     * carry every column of the table: the digest of a partial image is the digest of another
     * row.
     *
     * @param record the change
     * @return the identifier of the document of the row before the change, {@code null} when it
     *         is not known
     */
    public static String oldIdOf(SinkRecord record) {
        String beforeKey = record.beforeKey();
        if (beforeKey != null && !beforeKey.isEmpty()) {
            return beforeKey;
        }
        if (record.key() != null && !record.key().isEmpty()) {
            // The message has a key but the image before the change has none: the identity of
            // the row before the change cannot be computed (the capture sent a partial image).
            return null;
        }
        if (!isComplete(record.schema(), record.before())) {
            return null;
        }
        return digest(record.before());
    }

    /**
     * Whether the image before a change carries every column of the table.
     *
     * <p>A column that is not in the image is a column whose value is not known (the capture
     * sent a partial image, {@code binlog_row_image=MINIMAL}): the digest of such an image is
     * the digest of another row, and it would address a document that does not exist.
     *
     * @param schema the schema of the table of the change
     * @param before the image before the change
     * @return whether the image carries every column of the table
     */
    private static boolean isComplete(TableSchemaInfo schema, Map<String, Object> before) {
        if (schema == null || schema.isEmpty() || before == null || before.isEmpty()) {
            return false;
        }
        if (before.size() != schema.columns().size()) {
            return false;
        }
        for (ColumnSchema column : schema.columns()) {
            if (!before.containsKey(column.name())) {
                return false;
            }
        }
        return true;
    }

    /**
     * The document of a change.
     *
     * @param record     the change
     * @param includeMeta whether the metadata of the change is added to the document
     * @param includeFts  whether the column of the timestamp of the materialization is written to
     *                    the document
     * @return the document
     */
    public static ObjectNode document(SinkRecord record, boolean includeMeta, boolean includeFts) {
        return document(record, includeMeta, includeFts, EsMapping.fields(record.schema(), EsDecimal.SCALED_FLOAT));
    }

    /**
     * The document of a change.
     *
     * @param record     the change
     * @param includeMeta whether the metadata of the change is added to the document
     * @param includeFts  whether the column of the timestamp of the materialization is written to
     *                    the document
     * @param fields      the fields of the index, by the name of the column: they say how the
     *                    value is carried (a number, a text)
     * @return the document
     */
    public static ObjectNode document(
            SinkRecord record, boolean includeMeta, boolean includeFts, Map<String, EsField> fields) {
        ObjectNode document = NODES.objectNode();
        TableSchemaInfo schema = record.schema();
        for (Map.Entry<String, Object> entry : record.row().entrySet()) {
            String key = entry.getKey();
            boolean technical = RowConstants.SYNC_TS.equals(key) && !declares(schema, RowConstants.SYNC_TS);
            if (technical && !includeFts) {
                continue;
            }
            if (technical && declares(schema, EsSinkOptions.FTS_FIELD)) {
                // The source has a column of that name: that column is the one that is written
                // (it holds the value of the source), the timestamp is not written.
                continue;
            }
            String name = technical ? EsSinkOptions.FTS_FIELD : key;
            ColumnSchema column = schema == null ? null : schema.column(key);
            EsField field = fields == null ? null : fields.get(name);
            document.set(name, value(column, entry.getValue(), field));
        }
        if (includeMeta) {
            ObjectNode meta = document.putObject(EsSinkOptions.META_FIELD);
            meta.put("op", record.op() == null ? "" : record.op().name().toLowerCase(java.util.Locale.ROOT));
            meta.put("ts", record.ts());
            meta.put("db", record.database());
            meta.put("table", record.table());
            meta.put("source", record.topic());
            meta.put("key", record.key() == null ? "" : record.key());
        }
        return document;
    }

    /**
     * Whether the schema of the source declares a column of that name.
     *
     * @param schema the schema of the source, {@code null} when it is not known
     * @param name   the name of the column
     * @return whether the source has such a column
     */
    private static boolean declares(TableSchemaInfo schema, String name) {
        return schema != null && schema.column(name) != null;
    }

    /**
     * The value of a column, as it is written in the document.
     *
     * <p>The schema of the source decides how the value is read: a binary value is a base64
     * string (the {@code binary} of Elasticsearch is a base64 text as well), a JSON document is
     * a base64 string that holds a JSON text, a time is a text of the wall clock.
     *
     * <p>The field of the index decides how the value is written: a field that carries a text
     * gets the text of the value, so that not a digit is lost.
     *
     * @param column the schema of the column of the source, {@code null} when it is not known
     * @param value  the value of the row
     * @return the value of the document
     */
    public static JsonNode value(ColumnSchema column, Object value) {
        return value(column, value, null);
    }

    /**
     * The value of a column, as it is written in the document.
     *
     * @param column the schema of the column of the source, {@code null} when it is not known
     * @param value  the value of the row
     * @param field  the field of the index, {@code null} when it is not known
     * @return the value of the document
     */
    public static JsonNode value(ColumnSchema column, Object value, EsField field) {
        if (value == null) {
            return NODES.nullNode();
        }
        if (field != null && field.isText()) {
            // the field carries a text: the digits of the value are written as they are
            return NODES.textNode(textOf(value, column));
        }
        if (column == null) {
            return text(value);
        }
        switch (column.type()) {
            case ColumnSchema.BLOB:
            case ColumnSchema.BIT:
            case ColumnSchema.GEOMETRY:
                // the binary of Elasticsearch is a base64 text
                return NODES.textNode(String.valueOf(value));
            case ColumnSchema.JSON:
                return json(value);
            case ColumnSchema.TIME:
                return NODES.numberNode(millisOfMidnight(String.valueOf(value)));
            case ColumnSchema.DECIMAL: {
                BigDecimal decimal = decimal(value);
                if (decimal == null) {
                    // the value is not a number: the landing refuses it before it is written
                    return NODES.textNode(String.valueOf(value));
                }
                return NODES.numberNode(decimal);
            }
            case ColumnSchema.DATE:
            case ColumnSchema.DATETIME:
                return NODES.textNode(String.valueOf(value));
            default:
                return text(value);
        }
    }

    /**
     * The text of a value, for a field that carries a text.
     *
     * @param value  the value
     * @param column the schema of the column, {@code null} when it is not known
     * @return the text
     */
    private static String textOf(Object value, ColumnSchema column) {
        if (column != null && ColumnSchema.DECIMAL.equals(column.type())) {
            BigDecimal decimal = decimal(value);
            if (decimal != null) {
                // the digits of the decimal, without the exponent notation
                return decimal.toPlainString();
            }
        }
        return String.valueOf(value);
    }

    /**
     * A value that is neither a binary nor a JSON document.
     *
     * <p>The numbers are written as they are: a big integer and a decimal keep every digit of
     * them, they are never turned into a {@code long} or a {@code double} on the way.
     *
     * @param value the value
     * @return the value of the document
     */
    private static JsonNode text(Object value) {
        if (value instanceof BigInteger integer) {
            return NODES.numberNode(integer);
        }
        if (value instanceof BigDecimal decimal) {
            return NODES.numberNode(decimal);
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            return NODES.numberNode(((Number) value).longValue());
        }
        if (value instanceof Number number) {
            return NODES.numberNode(number.doubleValue());
        }
        if (value instanceof Boolean bool) {
            return NODES.booleanNode(bool);
        }
        return NODES.textNode(String.valueOf(value));
    }

    /**
     * A JSON document: the capture renders it as the base64 of the binary JSON of MySQL.
     *
     * @param value the value
     * @return the document of the value
     */
    private static JsonNode json(Object value) {
        String text = String.valueOf(value);
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(text);
        } catch (IllegalArgumentException e) {
            // the value is not a base64 string: it is the JSON text itself
            bytes = text.getBytes(StandardCharsets.UTF_8);
        }
        String decoded = JsonDocuments.text(bytes);
        try {
            return MAPPER.readTree(decoded);
        } catch (Exception e) {
            // the value is not a JSON document: it is stored as a text
            return NODES.textNode(decoded);
        }
    }

    /**
     * A decimal: the capture renders it as an exact decimal.
     *
     * @param value the value
     * @return the decimal, {@code null} when the value is not a number
     */
    private static BigDecimal decimal(Object value) {
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        if (value instanceof BigInteger integer) {
            return new BigDecimal(integer);
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        if (value instanceof Number number) {
            return BigDecimal.valueOf(number.doubleValue());
        }
        try {
            return new BigDecimal(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * The number of milliseconds since the midnight of a time.
     *
     * <p>The capture renders a time as a text of the wall clock ({@code 10:20:30.123456Z}).
     *
     * @param value the value
     * @return the number of milliseconds
     */
    public static long millisOfMidnight(String value) {
        String text = value.trim();
        if (text.endsWith("Z")) {
            text = text.substring(0, text.length() - 1);
        }
        String[] parts = text.split(":");
        try {
            long hours = Long.parseLong(parts[0]);
            long minutes = parts.length > 1 ? Long.parseLong(parts[1]) : 0;
            double seconds = parts.length > 2 ? Double.parseDouble(parts[2]) : 0d;
            return (hours * 3600L + minutes * 60L) * 1000L + Math.round(seconds * 1000d);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    /**
     * Appends one change to the body of a bulk request.
     *
     * <p>The body is the NDJSON of Elasticsearch: one line per action, one line per document. A
     * delete has no document.
     *
     * <p><b>An update whose row changed its identity</b> (its primary key changed) deletes the
     * document of the old identity before it writes the new one: without the delete, the index
     * would keep the document of the old identity next to the new one.
     *
     * @param sb          the buffer
     * @param index       the name of the index
     * @param record      the change
     * @param includeMeta whether the metadata of the change is added to the document
     * @param includeFts  whether the column of the timestamp of the materialization is written to
     *                    the document
     * @return the number of the actions that were appended
     */
    public static int append(
            StringBuilder sb, String index, SinkRecord record, boolean includeMeta, boolean includeFts) {
        return append(
                sb, index, record, includeMeta, includeFts, EsMapping.fields(record.schema(), EsDecimal.SCALED_FLOAT));
    }

    /**
     * Appends one change to the body of a bulk request.
     *
     * <p>A change can carry two actions (the document of the old identity is removed before the
     * new one is written), so the number of the actions it carries is returned: the answer of
     * the cluster holds one item per action, and the number of the item is the number of the
     * action.
     *
     * @param sb          the buffer
     * @param index       the name of the index
     * @param record      the change
     * @param includeMeta whether the metadata of the change is added to the document
     * @param includeFts  whether the column of the timestamp of the materialization is written to
     *                    the document
     * @param fields      the fields of the index, by the name of the column
     * @return the number of the actions that were appended
     */
    public static int append(
            StringBuilder sb,
            String index,
            SinkRecord record,
            boolean includeMeta,
            boolean includeFts,
            Map<String, EsField> fields) {
        String id = idOf(record);
        int actions = 0;
        for (String removal : removals(record, id)) {
            appendDelete(sb, index, removal);
            actions++;
        }
        if (record.op() == OpType.DELETE) {
            appendDelete(sb, index, id);
            return actions + 1;
        }
        ObjectNode action = NODES.objectNode();
        ObjectNode indexAction = action.putObject("index");
        indexAction.put("_index", index);
        indexAction.put("_id", id);
        sb.append(action.toString()).append('\n');
        sb.append(document(record, includeMeta, includeFts, fields).toString()).append('\n');
        return actions + 1;
    }

    /**
     * The identifiers of the documents that the change removes before it writes its own.
     *
     * <p>An update whose row changed its identity (its primary key changed) removes the
     * document of the old identity: without that delete the index would keep the document of
     * the old id next to the new one.
     *
     * <p><b>A capture that builds no keys</b> publishes no key at all: the identity of a row is
     * its content, and the content is encoded in an unambiguous way now. The documents that the
     * previous (ambiguous) encoding wrote are removed as well: the row moves to its new
     * identifier, and the document of the old identifier must not stay next to the new one.
     * The document of the content of the row and the document of the content of the row before
     * the change are the two documents that the old encoding could have written for that row.
     *
     * @param record the change
     * @param id     the identifier of the document of the change
     * @return the identifiers of the documents to remove
     */
    private static List<String> removals(SinkRecord record, String id) {
        List<String> removals = new ArrayList<>();
        String oldId = record.op() == OpType.DELETE ? null : oldIdOf(record);
        if (oldId != null && !oldId.equals(id)) {
            // the row changed its identity: the document of the old identity is removed
            removals.add(oldId);
        }
        if (hasKey(record)) {
            return removals;
        }
        // the document of the content of the row, under the previous encoding
        addRemoval(removals, legacyDigest(record.row()), id);
        if (oldId != null) {
            // the image before the change is complete: the document it had under the previous
            // encoding is removed as well
            addRemoval(removals, legacyDigest(record.before()), id);
        }
        return removals;
    }

    /**
     * Adds the identifier of a document to the documents to remove.
     *
     * @param removals the identifiers of the documents to remove
     * @param id       the identifier of the document to remove
     * @param current  the identifier of the document of the change
     */
    private static void addRemoval(List<String> removals, String id, String current) {
        if (id == null || id.equals(current) || removals.contains(id)) {
            return;
        }
        removals.add(id);
    }

    /**
     * @param record the change
     * @return whether the message of the change carries a key
     */
    private static boolean hasKey(SinkRecord record) {
        return record.key() != null && !record.key().isEmpty();
    }

    /**
     * Appends the action that removes a document.
     *
     * @param sb    the buffer
     * @param index the name of the index
     * @param id    the identifier of the document
     */
    private static void appendDelete(StringBuilder sb, String index, String id) {
        ObjectNode action = NODES.objectNode();
        ObjectNode delete = action.putObject("delete");
        delete.put("_index", index);
        delete.put("_id", id);
        sb.append(action.toString()).append('\n');
    }
}
