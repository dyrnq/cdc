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
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The dead letter: the messages that cannot be decoded are written there, so that they are not
 * lost when the sink skips them.
 *
 * <p>One file per message: the name carries the time, the process and a sequence number, so that
 * the files of two replicas of the same sink do not collide and that they can be sorted by time.
 *
 * <p>A failure to write is not fatal: the message is skipped anyway, so the partition is not
 * blocked by a directory that cannot be written.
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
     */
    void write(MqMessage message, String error) {
        if (dir == null) {
            return;
        }
        try {
            Files.createDirectories(dir);
            Path file = dir.resolve(name());
            Files.write(file, content(message, error).getBytes(StandardCharsets.UTF_8));
            LOG.warning("The message that cannot be decoded is written to the dead letter: " + file);
        } catch (Exception e) {
            LOG.log(
                    Level.WARNING,
                    "The message that cannot be decoded could not be written to the dead letter (" + dir + "): "
                            + e.getMessage());
        }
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
