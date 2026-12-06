package com.dyrnq.cdc.sink.es;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.KeyEncoder;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Tests of the documents of the changes and of the bulk request that carries them.
 */
class EsDocumentsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final TableSchemaInfo SCHEMA = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("amount", ColumnSchema.DECIMAL, 0, 10, 2, 0, true, false, false),
                    new ColumnSchema("payload", ColumnSchema.JSON, 0, 0, 0, 0, true, false, false),
                    new ColumnSchema("data", ColumnSchema.BLOB, 0, 0, 0, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false),
                    new ColumnSchema("created_time", ColumnSchema.TIME, 0, 0, 0, 3, true, false, false)),
            List.of("id"));

    private static byte[] hex(String text) {
        byte[] out = new byte[text.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(text.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    private static Map<String, Object> row() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 42L);
        row.put("name", "first");
        row.put("amount", "10.50");
        row.put("created_at", "2024-01-15T10:20:30.123Z");
        row.put("created_time", "10:20:30.123456Z");
        row.put("__cdc_f_ts", 1700000000000L);
        return row;
    }

    /**
     * The image of a row before a change: it carries every column of the schema (the image
     * before a change never carries the timestamp of the materialization).
     *
     * @return the image
     */
    private static Map<String, Object> beforeRow() {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 42L);
        before.put("name", "first");
        before.put("amount", "10.50");
        before.put("payload", "eyJhIjoxfQ==");
        before.put("data", "AQL/");
        before.put("created_at", "2024-01-15T10:20:30.123Z");
        before.put("created_time", "10:20:30.123456Z");
        return before;
    }

    /**
     * The row of a change: the content of the row and the timestamp of the materialization.
     *
     * @param content the content of the row
     * @return the row
     */
    private static Map<String, Object> rowOf(Map<String, Object> content) {
        Map<String, Object> row = new LinkedHashMap<>(content);
        row.put("__cdc_f_ts", 1700000000000L);
        return row;
    }

    private static SinkRecord record(OpType op, String key, Map<String, Object> row) {
        return new SinkRecord("flink.demo.t_order", key, op, "demo", "t_order", "", 1700000000000L, row, SCHEMA);
    }

    private static SinkRecord record(
            OpType op, String key, Map<String, Object> row, Map<String, Object> before, String beforeKey) {
        return new SinkRecord(
                "flink.demo.t_order", key, op, "demo", "t_order", "", 1700000000000L, row, SCHEMA, before, beforeKey);
    }

    private static String bulk(SinkRecord record) {
        StringBuilder sb = new StringBuilder();
        EsDocuments.append(sb, "demo.t_order", record, true, false);
        return sb.toString();
    }

    @Test
    @DisplayName("the identifier of a document is the key of the message")
    void theIdentifier() {
        assertEquals("42", EsDocuments.idOf(record(OpType.INSERT, "42", row())));
    }

    @Test
    @DisplayName("a message without a key gets the digest of the row")
    void noKey() {
        String first = EsDocuments.idOf(record(OpType.INSERT, null, row()));
        String second = EsDocuments.idOf(record(OpType.INSERT, "", row()));
        assertEquals(first, second);
        assertEquals(64, first.length());
    }

    @Test
    @DisplayName("two rows that have the same text do not share the identifier of their document")
    void twoRowsThatHaveTheSameText() {
        // The row {a = "1\nb=2"} and the row {a = "1", b = "2"} have the same text when the
        // columns are joined with a "=" and a newline: the old encoding gave them the same
        // document, and the second row overwrote the first one.
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("a", "1\nb=2");
        Map<String, Object> second = new LinkedHashMap<>();
        second.put("a", "1");
        second.put("b", "2");

        assertNotEquals(
                EsDocuments.digest(first),
                EsDocuments.digest(second),
                "two different rows must never share the identifier of their document");
        assertNotEquals(
                EsDocuments.idOf(record(OpType.INSERT, null, first)),
                EsDocuments.idOf(record(OpType.INSERT, null, second)),
                "two different rows must never share the identifier of their document");
    }

    @Test
    @DisplayName("the digest of a row does not depend on the way its columns are written")
    void theDigestIsUnambiguous() {
        // the same row, written in two ways: the order of the columns does not matter
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("a", "1");
        first.put("b", "2");
        Map<String, Object> second = new LinkedHashMap<>();
        second.put("b", "2");
        second.put("a", "1");

        assertEquals(EsDocuments.digest(first), EsDocuments.digest(second));
    }

    @Test
    @DisplayName("a NULL and a text that holds 'null' are two different rows")
    void aNullAndAText() {
        Map<String, Object> nothing = new LinkedHashMap<>();
        nothing.put("a", null);
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("a", "null");

        assertNotEquals(EsDocuments.digest(nothing), EsDocuments.digest(text));
    }

    @Test
    @DisplayName("the values of two different types are two different rows")
    void theValuesOfDifferentTypes() {
        Map<String, Object> number = new LinkedHashMap<>();
        number.put("a", 1L);
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("a", "1");
        Map<String, Object> decimal = new LinkedHashMap<>();
        decimal.put("a", new java.math.BigDecimal("1"));

        assertNotEquals(EsDocuments.digest(number), EsDocuments.digest(text));
        assertNotEquals(EsDocuments.digest(number), EsDocuments.digest(decimal));
        assertNotEquals(EsDocuments.digest(text), EsDocuments.digest(decimal));
    }

    @Test
    @DisplayName("the name of a column is part of the identity of a row")
    void theNameOfAColumn() {
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("a", "1");
        Map<String, Object> second = new LinkedHashMap<>();
        second.put("b", "1");

        assertNotEquals(EsDocuments.digest(first), EsDocuments.digest(second));
    }

    @Test
    @DisplayName("the document of the old encoding of a row is removed when the row is written")
    void theDocumentOfTheOldEncoding() throws Exception {
        Map<String, Object> before = beforeRow();
        String[] lines =
                bulk(record(OpType.UPDATE_AFTER, null, row(), before, null)).split("\n");

        // the document that the old encoding wrote for this row is removed, so that it does not
        // stay next to the new one
        List<String> removed = new ArrayList<>();
        for (String line : lines) {
            JsonNode action = MAPPER.readTree(line);
            if (action.has("delete")) {
                removed.add(action.path("delete").path("_id").asText());
            }
        }
        assertTrue(
                removed.contains(EsDocuments.legacyDigest(row())),
                "the document of the old encoding was not removed: " + removed);
        assertTrue(
                removed.contains(EsDocuments.legacyDigest(before)),
                "the document of the old encoding of the row before the change was not removed: " + removed);
    }

    @Test
    @DisplayName("two rows of a composite key do not share the identifier of their document")
    void twoRowsDoNotShareTheIdentifier() throws Exception {
        // the two rows of a composite key that a plain join of the values cannot tell apart
        String first = KeyEncoder.encode(List.of("x|y", "z"));
        String second = KeyEncoder.encode(List.of("x", "y|z"));

        assertNotEquals(first, second, "two different rows must never have the same key");
        assertNotEquals(
                EsDocuments.idOf(record(OpType.INSERT, first, row())),
                EsDocuments.idOf(record(OpType.INSERT, second, row())),
                "two different rows must never share the identifier of their document");

        // the bulk request carries the two identifiers
        StringBuilder sb = new StringBuilder();
        EsDocuments.append(sb, "demo.t_order", record(OpType.INSERT, first, row()), true, false);
        EsDocuments.append(sb, "demo.t_order", record(OpType.INSERT, second, row()), true, false);
        String[] lines = sb.toString().split("\n");
        assertEquals(4, lines.length);
        assertNotEquals(
                MAPPER.readTree(lines[0]).path("index").path("_id").asText(),
                MAPPER.readTree(lines[2]).path("index").path("_id").asText(),
                "the two documents must not have the same identifier");
    }

    @Test
    @DisplayName("the values keep their type")
    void theValues() throws Exception {
        Map<String, Object> values = new LinkedHashMap<>(row());
        values.put("payload", Base64.getEncoder().encodeToString("{\"a\":1}".getBytes(StandardCharsets.UTF_8)));
        values.put("data", Base64.getEncoder().encodeToString(new byte[] {1, 2, (byte) 0xFF}));
        JsonNode document = EsDocuments.document(record(OpType.INSERT, "42", values), false, false);
        assertEquals(42, document.path("id").asLong());
        assertEquals("first", document.path("name").asText());
        assertEquals(10.5, document.path("amount").asDouble());
        assertEquals(1, document.path("payload").path("a").asInt());
        assertEquals("AQL/", document.path("data").asText());
        assertEquals("2024-01-15T10:20:30.123Z", document.path("created_at").asText());
        assertEquals(37230123, document.path("created_time").asLong());
    }

    @Test
    @DisplayName("a JSON document of the binary JSON of MySQL is the document of the source")
    void aJsonDocumentOfMySql() throws Exception {
        Map<String, Object> values = new LinkedHashMap<>(row());
        // the capture publishes the base64 of the binary JSON of MySQL: the document of the
        // source is {"k1":5}
        values.put("payload", Base64.getEncoder().encodeToString(hex("0001000d000b0002000505006b31")));
        JsonNode document = EsDocuments.document(record(OpType.INSERT, "42", values), false, false);
        assertEquals(5, document.path("payload").path("k1").asInt());
    }

    @Test
    @DisplayName("a big integer keeps every digit of it")
    void aBigInteger() throws Exception {
        // the biggest unsigned 64 bit integer: it does not fit in a signed one
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, true)), List.of());
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("id", new java.math.BigInteger("18446744073709551615"));
        SinkRecord record = new SinkRecord(
                "flink.demo.t_order", "1", OpType.INSERT, "demo", "t_order", "", 1700000000000L, values, schema);

        JsonNode document = EsDocuments.document(record, false, false);

        assertEquals("18446744073709551615", document.path("id").asText());
        assertTrue(document.path("id").isBigInteger(), "the value is not a number any more");
        assertEquals(
                new java.math.BigInteger("18446744073709551615"),
                document.path("id").bigIntegerValue());
    }

    @Test
    @DisplayName("a decimal keeps every digit of it")
    void aBigDecimal() throws Exception {
        Map<String, Object> values = new LinkedHashMap<>(row());
        values.put("amount", new java.math.BigDecimal("12345678901234567890.1234"));

        JsonNode document = EsDocuments.document(record(OpType.INSERT, "42", values), false, false);

        assertEquals("12345678901234567890.1234", document.path("amount").asText());
        assertEquals(
                0,
                document.path("amount").decimalValue().compareTo(new java.math.BigDecimal("12345678901234567890.1234")),
                "the digits of the decimal were lost");
    }

    @Test
    @DisplayName("a decimal that is carried by a text field is written as its digits")
    void aDecimalAsText() throws Exception {
        Map<String, Object> values = new LinkedHashMap<>(row());
        values.put("amount", new java.math.BigDecimal("12345678901234567890.1234"));
        Map<String, EsField> fields = Map.of("amount", EsField.text());

        JsonNode document = EsDocuments.document(record(OpType.INSERT, "42", values), false, false, fields);

        assertEquals("12345678901234567890.1234", document.path("amount").asText());
        assertTrue(document.path("amount").isTextual(), "the value is not a text");
    }

    @Test
    @DisplayName("the column of the timestamp of the materialization is left out")
    void theTimestampOfTheMaterialization() {
        JsonNode document = EsDocuments.document(record(OpType.INSERT, "42", row()), false, false);
        assertFalse(document.has("f_ts"));
        JsonNode withFts = EsDocuments.document(record(OpType.INSERT, "42", row()), false, true);
        assertTrue(withFts.has("f_ts"));
    }

    @Test
    @DisplayName("a column of the source named f_ts keeps its value in the document")
    void aColumnOfTheSourceNamedFtsKeepsItsValue() {
        // The timestamp of the materialization travels under its technical name, so it never
        // takes the place of a column of the source: the field f_ts holds the value of the
        // source, not the wall clock of the capture.
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"));
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("id", 42L);
        values.put("f_ts", 1700000000123L);
        values.put("__cdc_f_ts", 1700000000999L);
        SinkRecord record = new SinkRecord(
                "flink.demo.t_order", "42", OpType.INSERT, "demo", "t_order", "", 1700000000000L, values, schema);

        JsonNode document = EsDocuments.document(record, false, true);

        assertEquals(
                1700000000123L,
                document.path("f_ts").asLong(),
                "the value of the column of the source was replaced by the timestamp of the capture");
    }

    @Test
    @DisplayName("the metadata of the change is added to the document")
    void theMetadata() throws Exception {
        JsonNode document = EsDocuments.document(record(OpType.UPDATE_AFTER, "42", row()), true, false);
        JsonNode meta = document.path("__cdc");
        assertEquals("update_after", meta.path("op").asText());
        assertEquals("demo", meta.path("db").asText());
        assertEquals("t_order", meta.path("table").asText());
        assertEquals("flink.demo.t_order", meta.path("source").asText());
        assertEquals("42", meta.path("key").asText());
        assertEquals(1700000000000L, meta.path("ts").asLong());
    }

    @Test
    @DisplayName("the bulk request holds an action and a document per change")
    void theBulkRequest() throws Exception {
        String[] lines = bulk(record(OpType.INSERT, "42", row())).split("\n");
        assertEquals(2, lines.length);
        JsonNode action = MAPPER.readTree(lines[0]);
        assertEquals("demo.t_order", action.path("index").path("_index").asText());
        assertEquals("42", action.path("index").path("_id").asText());
        JsonNode document = MAPPER.readTree(lines[1]);
        assertEquals(42, document.path("id").asLong());
    }

    @Test
    @DisplayName("a delete holds no document")
    void aDelete() throws Exception {
        String[] lines = bulk(record(OpType.DELETE, "42", row())).split("\n");
        assertEquals(1, lines.length);
        JsonNode action = MAPPER.readTree(lines[0]);
        assertEquals("demo.t_order", action.path("delete").path("_index").asText());
        assertEquals("42", action.path("delete").path("_id").asText());
    }

    @Test
    @DisplayName("an update that changes the identity of its row removes the document of the old identity")
    void anUpdateThatChangesTheIdentity() throws Exception {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 41L);
        before.put("name", "first");

        String[] lines =
                bulk(record(OpType.UPDATE_AFTER, "42", row(), before, "41")).split("\n");

        // the delete of the old document, then the action and the document of the new one
        assertEquals(3, lines.length);
        JsonNode delete = MAPPER.readTree(lines[0]);
        assertEquals("demo.t_order", delete.path("delete").path("_index").asText());
        assertEquals("41", delete.path("delete").path("_id").asText());
        JsonNode index = MAPPER.readTree(lines[1]);
        assertEquals("42", index.path("index").path("_id").asText());
        assertEquals(42, MAPPER.readTree(lines[2]).path("id").asLong());
    }

    @Test
    @DisplayName("an update that keeps the identity of its row only writes the document")
    void anUpdateThatKeepsTheIdentity() throws Exception {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 42L);
        before.put("name", "first");

        String[] lines =
                bulk(record(OpType.UPDATE_AFTER, "42", row(), before, "42")).split("\n");

        // no delete: the document of the row is replaced by the upsert
        assertEquals(2, lines.length);
        assertEquals("42", MAPPER.readTree(lines[0]).path("index").path("_id").asText());
    }

    @Test
    @DisplayName("an update whose row before it is not known only writes the document")
    void anUpdateWithoutTheImageBeforeIt() throws Exception {
        String[] lines = bulk(record(OpType.UPDATE_AFTER, "42", row())).split("\n");

        // the document of the old identity cannot be known: nothing is removed
        assertEquals(2, lines.length);
        assertEquals("42", MAPPER.readTree(lines[0]).path("index").path("_id").asText());
    }

    @Test
    @DisplayName("the identifier of a document does not depend on the moment the message was published")
    void theIdentifierIsTheSameOnEveryMessage() {
        // the same row, published twice: the timestamp of the materialization is different
        Map<String, Object> first = row();
        Map<String, Object> second = row();
        second.put("__cdc_f_ts", 1700000000123L);

        assertEquals(
                EsDocuments.idOf(record(OpType.INSERT, null, first)),
                EsDocuments.idOf(record(OpType.INSERT, null, second)));
    }

    @Test
    @DisplayName("the document of the row before an update is found when the capture builds no keys")
    void anUpdateWithoutKeys() throws Exception {
        // The capture publishes no key (key-strategy=NONE): the identity of the row is its
        // content, so the document of the row before the change is the digest of the image
        // before the change.
        Map<String, Object> before = beforeRow();
        String[] lines =
                bulk(record(OpType.UPDATE_AFTER, null, row(), before, null)).split("\n");

        // the delete of the document of the old content, then the action and the document of the new one
        assertEquals(5, lines.length);
        JsonNode delete = MAPPER.readTree(lines[0]);
        assertEquals("demo.t_order", delete.path("delete").path("_index").asText());
        assertEquals(
                EsDocuments.digest(before), delete.path("delete").path("_id").asText());
        // it is the document the insert of that row wrote
        assertEquals(
                EsDocuments.idOf(record(OpType.INSERT, null, rowOf(before))),
                delete.path("delete").path("_id").asText());
        // the documents of the old encoding of the row are removed as well
        assertEquals(
                EsDocuments.legacyDigest(row()),
                MAPPER.readTree(lines[1]).path("delete").path("_id").asText());
        assertEquals(
                EsDocuments.legacyDigest(before),
                MAPPER.readTree(lines[2]).path("delete").path("_id").asText());
        JsonNode index = MAPPER.readTree(lines[3]);
        assertEquals(EsDocuments.digest(row()), index.path("index").path("_id").asText());
        assertEquals(42, MAPPER.readTree(lines[4]).path("id").asLong());
    }

    @Test
    @DisplayName("an update that does not change the content of the row only writes the document")
    void anUpdateWithoutKeysAndWithoutChange() throws Exception {
        Map<String, Object> before = beforeRow();
        String[] lines = bulk(record(OpType.UPDATE_AFTER, null, rowOf(before), before, null))
                .split("\n");

        // the content of the row did not change: the document of the row is replaced by the
        // upsert, only the document of the old encoding is removed
        assertEquals(3, lines.length);
        assertEquals(
                EsDocuments.legacyDigest(before),
                MAPPER.readTree(lines[0]).path("delete").path("_id").asText());
        assertEquals(
                EsDocuments.digest(before),
                MAPPER.readTree(lines[1]).path("index").path("_id").asText());
    }

    @Test
    @DisplayName("the document of the row before an update is not found when the image before it is partial")
    void anUpdateWithoutKeysAndAPartialImage() throws Exception {
        // the capture sent a partial image (binlog_row_image=MINIMAL): the digest of that image
        // is the digest of another row
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 42L);

        assertNull(EsDocuments.oldIdOf(record(OpType.UPDATE_AFTER, null, row(), before, null)));
        String[] lines =
                bulk(record(OpType.UPDATE_AFTER, null, row(), before, null)).split("\n");
        // the document of the row before the change is not known: only the document of the old
        // encoding is removed
        assertEquals(3, lines.length);
        assertEquals(
                EsDocuments.legacyDigest(row()),
                MAPPER.readTree(lines[0]).path("delete").path("_id").asText());
    }

    @Test
    @DisplayName("the document of the row before an update is not found when the capture published no image")
    void anUpdateWithoutKeysAndWithoutImage() {
        assertNull(EsDocuments.oldIdOf(record(OpType.UPDATE_AFTER, null, row(), Map.of(), null)));
    }

    @Test
    @DisplayName("the document of the row before an update is not found when the message has a key")
    void anUpdateWithAKeyAndAPartialImage() {
        // the message has a key but the image before the change does not: the identity of the
        // row before the change cannot be computed
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 42L);
        assertNull(EsDocuments.oldIdOf(record(OpType.UPDATE_AFTER, "42", row(), before, null)));
    }

    @Test
    @DisplayName("a delete without a key removes the document of the row")
    void aDeleteWithoutKeys() throws Exception {
        String[] lines = bulk(record(OpType.DELETE, null, row())).split("\n");

        // the document of the row and the document of the old encoding of the row are removed
        assertEquals(2, lines.length);
        JsonNode action = MAPPER.readTree(lines[0]);
        assertEquals("demo.t_order", action.path("delete").path("_index").asText());
        assertEquals(
                EsDocuments.legacyDigest(row()),
                action.path("delete").path("_id").asText());
        JsonNode current = MAPPER.readTree(lines[1]);
        assertEquals(
                EsDocuments.digest(row()), current.path("delete").path("_id").asText());
    }
}
