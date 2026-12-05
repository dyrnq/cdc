package com.dyrnq.cdc.sink;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The dead letter: the messages that cannot be decoded and the changes that cannot be landed are
 * written there, so that they are not lost when the sink skips them.
 *
 * <p>One file per message: the name carries the time, the process and a sequence number, so that
 * the files of two replicas of the same sink do not collide and that they can be sorted by time.
 *
 * <p><b>A failure to write is fatal for the change that was to be written</b>: the dead letter is
 * the last copy of a change the sink drops, so a change that cannot be written there must not be
 * dropped either. The write throws {@link DeadLetterWriteException}, and the sink blocks the
 * batch instead of committing the offset: nothing is lost, and the directory that cannot be
 * written is visible in the log and in the status.
 */
class DeadLetter {

    private static final Logger LOG = Logger.getLogger(DeadLetter.class.getName());

    /**
     * The format of the name of the files.
     */
    private static final DateTimeFormatter NAME = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS");

    /**
     * The directory of the dead letter, {@code null} when it is disabled.
     */
    private final Path dir;

    /**
     * The number of the files that were written by this process.
     */
    private final AtomicLong sequence = new AtomicLong();

    /**
     * The number of the writes that failed.
     */
    private final AtomicLong failures = new AtomicLong();

    private final ObjectMapper mapper = new ObjectMapper();

    /**
     * @param dir the directory of the dead letter, empty or {@code null} disables it
     */
    DeadLetter(String dir) {
        this.dir = dir == null || dir.isBlank() ? null : Path.of(dir.trim());
    }

    /**
     * @return whether the dead letter is enabled
     */
    boolean isEnabled() {
        return dir != null;
    }

    /**
     * Writes a message that cannot be decoded.
     *
     * @param message the message
     * @param error   the reason why it cannot be decoded
     * @throws DeadLetterWriteException when the message cannot be written: it must not be skipped
     *         then, because the dead letter is its last copy
     */
    void write(MqMessage message, String error) {
        if (dir == null) {
            return;
        }
        Path file;
        try {
            Files.createDirectories(dir);
            file = dir.resolve(name());
            Files.write(file, content(message, error).getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            failures.incrementAndGet();
            String reason = "The message that cannot be decoded could not be written to the dead letter (" + dir + "): "
                    + e.getMessage();
            LOG.log(Level.SEVERE, reason, e);
            throw new DeadLetterWriteException(reason, e);
        }
        LOG.warning("The message that cannot be decoded is written to the dead letter: " + file);
    }

    /**
     * Writes a change that cannot be landed.
     *
     * <p>The file carries the change itself (its operation, its table, its row and its schema),
     * so that it can be replayed into the destination once the reason of the failure is gone.
     *
     * @param record the change
     * @param error  the reason why it cannot be landed
     * @throws DeadLetterWriteException when the change cannot be written: it must not be dropped
     *         then, because the dead letter is its last copy
     */
    void write(SinkRecord record, String error) {
        if (dir == null || record == null) {
            return;
        }
        Path file;
        try {
            Files.createDirectories(dir);
            file = dir.resolve(name());
            Files.write(file, content(record, error).getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            failures.incrementAndGet();
            String reason = "The change that cannot be landed could not be written to the dead letter (" + dir + "): "
                    + e.getMessage();
            LOG.log(Level.SEVERE, reason, e);
            throw new DeadLetterWriteException(reason, e);
        }
        LOG.warning("The change that cannot be landed is written to the dead letter: " + file);
    }

    /**
     * @return the number of the writes that failed
     */
    long failures() {
        return failures.get();
    }

    /**
     * @return the name of the file of a message
     */
    private String name() {
        return NAME.format(LocalDateTime.now())
                + "-"
                + ProcessHandle.current().pid()
                + "-"
                + sequence.incrementAndGet()
                + ".json";
    }

    /**
     * Renders the message as a JSON document.
     *
     * @param message the message
     * @param error   the reason why it cannot be decoded
     * @return the JSON
     */
    private String content(MqMessage message, String error) {
        ObjectNode root = mapper.createObjectNode();
        root.put("kind", "message");
        root.put("ts", System.currentTimeMillis());
        root.put("topic", message.getTopic());
        if (message.getKey() != null) {
            root.put("key", message.getKey());
        }
        root.put("error", error);
        ObjectNode headers = root.putObject("headers");
        Map<String, String> hs = message.getHeaders();
        if (hs != null) {
            for (Map.Entry<String, String> e : hs.entrySet()) {
                headers.put(e.getKey(), e.getValue());
            }
        }
        byte[] value = message.getValue();
        if (value != null) {
            String text = text(value);
            root.put("encoding", text == null ? "base64" : "utf-8");
            root.put("value", text == null ? Base64.getEncoder().encodeToString(value) : text);
        }
        try {
            return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root);
        } catch (Exception e) {
            // the mapper only fails on a broken document, which cannot happen here
            return "{\"error\":\"" + error + "\"}";
        }
    }

    /**
     * Renders the change as a JSON document.
     *
     * <p>The row and the schema are written as they are, so that the change can be replayed into
     * the destination once the reason of the failure is gone.
     *
     * @param record the change
     * @param error  the reason why it cannot be landed
     * @return the JSON
     */
    private String content(SinkRecord record, String error) {
        ObjectNode root = mapper.createObjectNode();
        root.put("kind", "record");
        root.put("ts", System.currentTimeMillis());
        root.put("topic", record.topic());
        root.put("key", record.key());
        root.put("op", record.op() == null ? "" : record.op().name().toLowerCase(Locale.ROOT));
        root.put("db", record.database());
        root.put("table", record.table());
        root.put("eventTs", record.ts());
        root.put("error", error);
        ObjectNode row = root.putObject("row");
        for (Map.Entry<String, Object> e : record.row().entrySet()) {
            Object value = e.getValue();
            if (value == null) {
                row.putNull(e.getKey());
            } else {
                // the value is written as it is: a number stays a number
                row.putPOJO(e.getKey(), value);
            }
        }
        try {
            JsonNode schema = mapper.valueToTree(record.schema());
            if (schema == null) {
                root.putNull("schema");
            } else {
                root.set("schema", schema);
            }
        } catch (Exception e) {
            // the schema is a nice-to-have: the change is written anyway
            root.put("schema", String.valueOf(record.schema()));
        }
        try {
            return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root);
        } catch (Exception e) {
            // the mapper only fails on a broken document, which cannot happen here
            return "{\"error\":\"" + error + "\"}";
        }
    }

    /**
     * Decodes the payload of a message as text.
     *
     * @param value the payload
     * @return the text, {@code null} when the payload is not valid UTF-8 (it is then written as
     *         base64)
     */
    private static String text(byte[] value) {
        CharsetDecoder decoder = StandardCharsets.UTF_8
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            return decoder.decode(ByteBuffer.wrap(value)).toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }
}
