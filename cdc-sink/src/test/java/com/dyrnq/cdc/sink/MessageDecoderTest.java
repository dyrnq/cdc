package com.dyrnq.cdc.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.mq.SchemaCodec;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * Tests of the decoding of the messages of the queue.
 *
 * <p>They cover the messages that cannot be decoded (the poison messages): they must not block
 * the partition, they are counted and they land in the dead letter.
 */
class MessageDecoderTest {

    /**
     * @param value the payload of the message
     * @return a message of the topic of the test
     */
    private static MqMessage message(String value) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        headers.put(CdcHeaders.TABLE, "t_order");
        headers.put(CdcHeaders.TS, "1700000000000");
        return new MqMessage("flink.demo.t_order", "42", value.getBytes(StandardCharsets.UTF_8), headers);
    }

    /**
     * @param policy the policy of the poison messages
     * @param dir    the directory of the dead letter
     * @return the decoder
     */
    private static MessageDecoder decoder(String policy, Path dir) {
        SinkConfig config = new SinkConfig();
        config.poisonPolicy = policy;
        config.deadLetterDir = dir == null ? "" : dir.toString();
        return new MessageDecoder(config, new DeadLetter(config.deadLetterDir));
    }

    /**
     * @param dir the directory of the dead letter
     * @return the decoder with the default policy and the dead letter in the directory
     */
    private static MessageDecoder decoder(Path dir) {
        return decoder("skip", dir);
    }

    /**
     * @param dir the directory of the dead letter
     * @return the names of the files of the dead letter
     * @throws IOException when the directory cannot be read
     */
    private static List<String> deadLetters(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(dir)) {
            List<String> names = new ArrayList<>();
            files.forEach(f -> names.add(f.getFileName().toString()));
            return names;
        }
    }

    @Test
    @DisplayName("a message of the protocol is decoded into a change")
    void aMessageIsDecoded() throws Exception {
        MessageDecoder decoder = decoder(null);

        List<SinkRecord> records = decoder.decode(List.of(message("{\"op\":0,\"row\":{\"id\":42}}")));

        assertEquals(1, records.size(), "the message was not decoded: " + records.size());
        SinkRecord record = records.get(0);
        assertEquals(OpType.INSERT, record.op());
        assertEquals("flink.demo.t_order", record.topic());
        assertEquals("42", record.key());
        assertEquals("demo", record.database());
        assertEquals("t_order", record.table());
        assertEquals(1700000000000L, record.ts());
        assertEquals(42, record.row().get("id"));
        assertEquals(0, decoder.poisoned(), "a valid message was counted as poison");
    }

    @Test
    @DisplayName("an empty message is skipped")
    void anEmptyMessageIsSkipped() throws Exception {
        MessageDecoder decoder = decoder(null);

        List<SinkRecord> records = decoder.decode(List.of(new MqMessage("flink.demo.t_order", "42", null, Map.of())));

        assertTrue(records.isEmpty(), "the empty message was not skipped: " + records.size());
        assertEquals(0, decoder.poisoned(), "the empty message was counted as poison");
    }

    @Test
    @DisplayName("a message that cannot be decoded is skipped, the partition is not blocked")
    void aPoisonMessageIsSkipped() throws Exception {
        MessageDecoder decoder = decoder(null);

        List<SinkRecord> records = decoder.decode(List.of(message("this is not json")));

        assertTrue(records.isEmpty(), "the poison message was not skipped: " + records.size());
        assertEquals(1, decoder.poisoned(), "the poison message was not counted");
        assertTrue(
                decoder.lastPoison().contains("flink.demo.t_order"),
                "the poison message is not described: " + decoder.lastPoison());
    }

    @Test
    @DisplayName("a message of another protocol is skipped")
    void aForeignMessageIsSkipped() throws Exception {
        MessageDecoder decoder = decoder(null);

        // no "op" at all
        decoder.decode(List.of(message("{\"row\":{\"id\":42}}")));
        assertEquals(1, decoder.poisoned(), "the message without op was not counted");

        // an op that this protocol does not know
        decoder.decode(List.of(message("{\"op\":99,\"row\":{\"id\":42}}")));
        assertEquals(2, decoder.poisoned(), "the message with an unknown op was not counted");
    }

    @Test
    @DisplayName("a change without a row is skipped")
    void aChangeWithoutARowIsSkipped() throws Exception {
        MessageDecoder decoder = decoder(null);

        // an insert without any column: there is nothing to land
        List<SinkRecord> records = decoder.decode(List.of(message("{\"op\":0}")));

        assertTrue(records.isEmpty(), "the change without a row was not skipped: " + records.size());
        assertEquals(1, decoder.poisoned(), "the change without a row was not counted");
    }

    @Test
    @DisplayName("a DDL without a row is not a poison message")
    void aDdlWithoutARowIsNotPoison() throws Exception {
        MessageDecoder decoder = decoder(null);

        // a DDL carries its statement in a header, it has no row: that is the normal thing
        List<SinkRecord> records = decoder.decode(List.of(message("{\"op\":4}")));

        assertEquals(1, records.size(), "the DDL was skipped: " + records.size());
        assertEquals(OpType.DDL, records.get(0).op());
        assertEquals(0, decoder.poisoned(), "the DDL was counted as poison");
    }

    @Test
    @DisplayName("a change without a table is skipped")
    void aChangeWithoutATableIsSkipped() throws Exception {
        MessageDecoder decoder = decoder(null);
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        MqMessage message = new MqMessage(
                "flink.demo.t_order", "42", "{\"op\":0,\"row\":{\"id\":42}}".getBytes(StandardCharsets.UTF_8), headers);

        List<SinkRecord> records = decoder.decode(List.of(message));

        assertTrue(records.isEmpty(), "the change without a table was not skipped: " + records.size());
        assertEquals(1, decoder.poisoned(), "the change without a table was not counted");
    }

    @Test
    @DisplayName("the messages around a poison message are still landed")
    void theBatchGoesOn() throws Exception {
        MessageDecoder decoder = decoder(null);

        List<SinkRecord> records = decoder.decode(List.of(
                message("{\"op\":0,\"row\":{\"id\":1}}"),
                message("this is not json"),
                message("{\"op\":2,\"row\":{\"id\":2}}")));

        assertEquals(2, records.size(), "the good messages of the batch were not decoded: " + records.size());
        assertEquals(OpType.INSERT, records.get(0).op());
        assertEquals(OpType.UPDATE_AFTER, records.get(1).op());
        assertEquals(1, decoder.poisoned(), "the poison message was not counted");
    }

    @Test
    @DisplayName("a poison message is written to the dead letter")
    void thePoisonMessageIsWrittenToTheDeadLetter(@TempDir Path dir) throws Exception {
        MessageDecoder decoder = decoder(dir);

        decoder.decode(List.of(message("this is not json")));

        List<String> files = deadLetters(dir);
        assertEquals(1, files.size(), "the dead letter holds " + files.size() + " files");
        String content = Files.readString(dir.resolve(files.get(0)), StandardCharsets.UTF_8);
        assertTrue(content.contains("flink.demo.t_order"), "the topic is missing: " + content);
        assertTrue(content.contains("\"key\""), "the key is missing: " + content);
        assertTrue(content.contains("this is not json"), "the payload is missing: " + content);
        assertTrue(content.contains("cdc.table"), "the headers are missing: " + content);
    }

    @Test
    @DisplayName("the dead letter can be switched off")
    void theDeadLetterCanBeSwitchedOff(@TempDir Path dir) throws Exception {
        MessageDecoder decoder = decoder("skip", null);

        decoder.decode(List.of(message("this is not json")));

        assertFalse(decoder.deadLetterEnabled(), "the dead letter is enabled although it is off");
        assertTrue(deadLetters(dir).isEmpty(), "a file was written although the dead letter is off");
    }

    @Test
    @DisplayName("the policy 'block' fails the batch, so that the partition waits")
    void theBlockPolicyFailsTheBatch() {
        MessageDecoder decoder = decoder("block", null);

        PoisonMessageException e =
                assertThrows(PoisonMessageException.class, () -> decoder.decode(List.of(message("this is not json"))));

        assertNotNull(e.getMessage());
        assertTrue(e.getMessage().contains("flink.demo.t_order"), e.getMessage());
        assertEquals(0, decoder.poisoned(), "the message was counted as skipped although the batch was blocked");
    }

    @Test
    @DisplayName("an unknown policy falls back to 'skip'")
    void anUnknownPolicyFallsBackToSkip() throws Exception {
        MessageDecoder decoder = decoder("nonsense", null);

        assertEquals("skip", decoder.policy(), "the policy is not the default one");

        List<SinkRecord> records = decoder.decode(List.of(message("this is not json")));

        assertTrue(records.isEmpty(), "the poison message was not skipped: " + records.size());
        assertEquals(1, decoder.poisoned(), "the poison message was not counted");
    }

    @Test
    @DisplayName("the timestamp of an older capture is brought into the current form")
    void theTimestampOfAnOlderCaptureIsNormalized() throws Exception {
        MessageDecoder decoder = decoder(null);

        // The captures of the older versions wrote the timestamp of the materialization under
        // the name f_ts, which a column of the source can have.
        List<SinkRecord> records =
                decoder.decode(List.of(message("{\"op\":0,\"row\":{\"id\":42,\"f_ts\":1700000000000}}")));

        SinkRecord record = records.get(0);
        assertNull(record.row().get("f_ts"), "the old name of the timestamp is still there");
        assertEquals(1700000000000L, record.row().get("__cdc_f_ts"), "the timestamp was not moved");
    }

    @Test
    @DisplayName("a column of the source named f_ts keeps its value")
    void aColumnOfTheSourceNamedFtsKeepsItsValue() throws Exception {
        MessageDecoder decoder = decoder(null);
        TableSchemaInfo schema = new TableSchemaInfo(
                List.of(
                        new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                        new ColumnSchema("f_ts", ColumnSchema.BIGINT, 0, 0, 0, 0, true, false, false)),
                List.of("id"));
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        headers.put(CdcHeaders.TABLE, "t_order");
        headers.put(CdcHeaders.TS, "1700000000000");
        headers.put(CdcHeaders.SCHEMA, new SchemaCodec().encode(schema));
        MqMessage message = new MqMessage(
                "flink.demo.t_order",
                "42",
                "{\"op\":0,\"row\":{\"id\":42,\"f_ts\":1700000000123}}".getBytes(StandardCharsets.UTF_8),
                headers);

        List<SinkRecord> records = decoder.decode(List.of(message));

        SinkRecord record = records.get(0);
        assertEquals(
                1700000000123L,
                record.row().get("f_ts"),
                "the value of the column of the source was replaced by the timestamp of the capture");
    }

    @Test
    @DisplayName("a message whose content is gone is skipped and counted")
    void aMessageWhoseContentIsGoneIsSkipped() throws Exception {
        MessageDecoder decoder = decoder(null);

        List<SinkRecord> records = decoder.decode(List.of(unreadable()));

        assertTrue(records.isEmpty(), "the message that cannot be landed was not skipped: " + records.size());
        assertEquals(1, decoder.poisoned(), "the loss of the content was not counted");
    }

    @Test
    @DisplayName("a message whose content is gone does not block the partition")
    void aMessageWhoseContentIsGoneDoesNotBlock() throws Exception {
        // The content of the message is gone for good: retrying it can never succeed, so it
        // must not block the partition, whatever the policy of the poison messages is.
        MessageDecoder decoder = decoder("block", null);

        List<SinkRecord> records = decoder.decode(List.of(unreadable()));

        assertTrue(records.isEmpty(), "the message that cannot be landed was not skipped: " + records.size());
        assertEquals(1, decoder.poisoned(), "the loss of the content was not counted");
    }

    @Test
    @DisplayName("a message whose content is gone is written to the dead letter")
    void aMessageWhoseContentIsGoneIsWrittenToTheDeadLetter(@TempDir Path dir) throws Exception {
        MessageDecoder decoder = decoder(dir);

        decoder.decode(List.of(unreadable()));

        List<String> files = deadLetters(dir);
        assertEquals(1, files.size(), "the dead letter holds " + files.size() + " files");
        String content = Files.readString(dir.resolve(files.get(0)), StandardCharsets.UTF_8);
        assertTrue(content.contains("flink.demo.t_order"), "the topic is missing: " + content);
        assertTrue(content.contains("trimmed"), "the reason of the loss is missing: " + content);
    }

    /**
     * @return a message whose content was trimmed in the queue before it could be read
     */
    private static MqMessage unreadable() {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        headers.put(CdcHeaders.TABLE, "t_order");
        headers.put(CdcHeaders.UNREADABLE, "the content of the entry 1700000000000-0 was trimmed in the stream");
        return new MqMessage("flink.demo.t_order", "42", new byte[0], headers);
    }

    @Test
    @DisplayName("a payload that is not text is written to the dead letter as base64")
    void aBinaryPayloadIsWrittenAsBase64(@TempDir Path dir) throws Exception {
        MessageDecoder decoder = decoder(dir);
        byte[] payload = {(byte) 0xff, (byte) 0xfe, 0x00, 0x41};
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        MqMessage message = new MqMessage("flink.demo.t_order", "42", payload, headers);

        decoder.decode(List.of(message));

        List<String> files = deadLetters(dir);
        assertEquals(1, files.size(), "the dead letter holds " + files.size() + " files");
        String content = Files.readString(dir.resolve(files.get(0)), StandardCharsets.UTF_8);
        assertTrue(content.contains("\"encoding\" : \"base64\""), "the payload is not base64: " + content);
        assertTrue(content.contains("//4AQQ=="), "the payload is missing: " + content);
    }
}
