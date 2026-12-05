package com.dyrnq.cdc.sink;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.model.MessageBody;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.RowConstants;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.mq.JsonCodec;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * Turns the messages of the queue into the changes to land.
 *
 * <p>A message whose body cannot be decoded is a <b>poison message</b>: it is broken for good, so
 * retrying it never succeeds. It therefore must not be retried in place — that would block the
 * partition (and with it the whole sink, since the batch is polled again) for ever. The policy
 * decides what happens to it:
 *
 * <ul>
 *     <li>{@code skip} (the default): the message is logged, counted and skipped, the rest of the
 *     batch is landed and the offset is committed, so that the partition moves on. The message is
 *     written to the dead letter, so that it is not lost;</li>
 *     <li>{@code block}: the batch fails and is retried in place, the partition waits for an
 *     operator (nothing is lost, but the sink does not move on either).</li>
 * </ul>
 *
 * <p>An empty message (a Kafka tombstone and the like) has no content to land, so it is skipped
 * as well — it is not retried, so it cannot block the partition either.
 *
 * <p>A message whose content is gone (the entry of the queue was trimmed before it could be
 * read, which only the Redis Streams do) is skipped as well, and it is written to the dead
 * letter: retrying it can never succeed, so it must not block the partition.
 */
class MessageDecoder {

    private static final Logger LOG = Logger.getLogger(MessageDecoder.class.getName());

    /**
     * The maximum size of the preview of the payload of a poison message in the log.
     */
    private static final int PREVIEW = 512;

    /**
     * The codec of the body.
     */
    private final JsonCodec codec = new JsonCodec();

    /**
     * The policy of the poison messages: {@code skip} or {@code block}.
     */
    private final String policy;

    /**
     * The dead letter of the messages that are skipped.
     */
    private final DeadLetter deadLetter;

    /**
     * The number of the messages that were skipped.
     */
    private final AtomicLong poisoned = new AtomicLong();

    /**
     * The description of the last message that could not be decoded.
     */
    private volatile String lastPoison = "";

    /**
     * @param config     the configuration of the sink
     * @param deadLetter the dead letter of the messages that are skipped; it is shared with the
     *                   landing, so that the files of the two do not collide
     */
    MessageDecoder(SinkConfig config, DeadLetter deadLetter) {
        this.policy = normalize(config.poisonPolicy);
        this.deadLetter = deadLetter;
    }

    /**
     * Turns a batch of messages into the changes to land.
     *
     * @param batch the polled messages
     * @return the changes, in the order of the binlog
     * @throws IOException when a message cannot be decoded and the policy is {@code block}
     */
    List<SinkRecord> decode(List<MqMessage> batch) throws IOException {
        List<SinkRecord> records = new ArrayList<>(batch.size());
        for (MqMessage message : batch) {
            String unreadable = message.header(CdcHeaders.UNREADABLE);
            if (unreadable != null && !unreadable.isBlank()) {
                // The content of the message is gone (the entry of the queue was trimmed before
                // it could be read): the change cannot be landed, and retrying it never
                // succeeds. It must not block the partition either.
                poison(message, unreadable, true);
                continue;
            }
            byte[] value = message.getValue();
            if (value == null || value.length == 0) {
                LOG.warning("Skipping empty message: topic=" + message.getTopic() + " key=" + message.getKey());
                continue;
            }
            MessageBody body;
            try {
                body = codec.decode(value);
            } catch (Exception e) {
                // the body is broken: retrying it never succeeds
                poison(message, e.getMessage());
                continue;
            }
            OpType op = JsonCodec.opTypeOf(body);
            if (op == null) {
                // the message is not a change of this protocol (a foreign message, or a change
                // type of a newer version): it cannot be landed
                poison(message, "unknown op " + body.getOp());
                continue;
            }
            String db = message.header(CdcHeaders.DB);
            String table = message.header(CdcHeaders.TABLE);
            if (op != OpType.DDL) {
                // a change of a row that cannot be landed: it is broken for good, so it must not
                // be retried for ever (the landing would fail on it again and again)
                if (body.getRow() == null || body.getRow().isEmpty()) {
                    poison(message, "the change has no row");
                    continue;
                }
                if (table == null || table.isBlank()) {
                    poison(message, "the change has no table");
                    continue;
                }
            }
            TableSchemaInfo schema = schemaOf(message);
            records.add(new SinkRecord(
                    message.getTopic(),
                    message.getKey(),
                    op,
                    db,
                    table,
                    message.header(CdcHeaders.DDL),
                    tsOf(message),
                    normalize(body.getRow(), schema),
                    schema,
                    body.getBefore(),
                    body.getBeforeKey()));
        }
        return records;
    }

    /**
     * Brings the row of a message into the current form.
     *
     * <p>The captures of the older versions wrote the timestamp of the materialization under the
     * name {@code f_ts}, which a column of the source can have: the value under that name is the
     * timestamp only when the source has no column of that name. The value is then moved to the
     * technical name, so that the landings have a single name to look for.
     *
     * @param row    the row of the message
     * @param schema the schema of the table, {@code null} when the message carries none
     * @return the row in the current form
     */
    static Map<String, Object> normalize(Map<String, Object> row, TableSchemaInfo schema) {
        if (row == null || row.containsKey(RowConstants.SYNC_TS) || !row.containsKey(RowConstants.LEGACY_SYNC_TS)) {
            return row;
        }
        if (schema != null && schema.column(RowConstants.LEGACY_SYNC_TS) != null) {
            // the source has a column of that name: the value is the value of that column
            return row;
        }
        Map<String, Object> normalized = new LinkedHashMap<>(row);
        Object ts = normalized.remove(RowConstants.LEGACY_SYNC_TS);
        normalized.put(RowConstants.SYNC_TS, ts);
        return normalized;
    }

    /**
     * Handles a message that cannot be decoded.
     *
     * @param message the message
     * @param reason  the reason why it cannot be decoded
     * @throws PoisonMessageException when the policy is {@code block}: the batch is then retried
     *         in place
     */
    private void poison(MqMessage message, String reason) throws PoisonMessageException {
        poison(message, reason, false);
    }

    /**
     * Handles a message that cannot be decoded.
     *
     * @param message      the message
     * @param reason       the reason why it cannot be decoded
     * @param unrecoverable whether the content of the message is gone for good: the message is
     *                      then skipped whatever the policy is, because retrying it can never
     *                      succeed and blocking the partition would not bring it back
     * @throws PoisonMessageException when the policy is {@code block}: the batch is then retried
     *         in place
     */
    private void poison(MqMessage message, String reason, boolean unrecoverable) throws PoisonMessageException {
        String detail = "topic=" + message.getTopic() + " key=" + message.getKey() + ": " + reason;
        boolean first = !detail.equals(lastPoison);
        lastPoison = detail;
        if ("skip".equals(policy) || unrecoverable) {
            try {
                deadLetter.write(message, reason);
            } catch (DeadLetterWriteException e) {
                if (!unrecoverable) {
                    // The dead letter is the last copy of the message: if it cannot be written,
                    // the message must not be skipped either, or it is lost without a trace. The
                    // batch waits instead: the offset is not committed and the partition waits for
                    // an operator (or for the directory to become writable again).
                    LOG.log(
                            Level.SEVERE,
                            "The message cannot be decoded and it cannot be written to the dead letter, the batch is"
                                    + " blocked: " + detail,
                            e);
                    throw new PoisonMessageException(
                            message.getTopic(),
                            message.getKey(),
                            reason + " (the dead letter cannot be written: " + e.getMessage() + ")",
                            true);
                }
                // The content of the message is gone for good: the dead letter cannot bring it
                // back. Blocking the partition would not help, so the message is skipped and
                // the failure of the dead letter is loud.
                LOG.log(
                        Level.SEVERE,
                        "The content of the message is gone and it cannot be written to the dead letter, it is skipped"
                                + " anyway: " + detail,
                        e);
            }
            poisoned.incrementAndGet();
            String what = unrecoverable ? "The content of the message is gone" : "The message cannot be decoded";
            LOG.log(Level.SEVERE, what + ", it is skipped: " + detail + " payload=" + preview(message.getValue()));
            return;
        }
        if (first) {
            // the retries of the batch are logged by the caller, one line per attempt
            LOG.log(
                    Level.SEVERE,
                    "The message cannot be decoded, the batch is blocked (poison-policy=block): " + detail + " payload="
                            + preview(message.getValue()));
        }
        throw new PoisonMessageException(message.getTopic(), message.getKey(), reason);
    }

    /**
     * @param message the message
     * @return the timestamp of the binlog event (epoch millis), 0 when the header is missing or
     *         broken
     */
    private static long tsOf(MqMessage message) {
        String ts = message.header(CdcHeaders.TS);
        if (ts == null || ts.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(ts.trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    /**
     * Reads the schema of the table out of the {@code cdc.schema} header.
     *
     * <p>A message of a capture that does not publish the header (an older capture) has no
     * schema: a landing implementation then has to fall back to the values of the row alone.
     *
     * @param message the message
     * @return the schema of the table, {@code null} when the header is missing or broken
     */
    private TableSchemaInfo schemaOf(MqMessage message) {
        String schema = message.header(CdcHeaders.SCHEMA);
        if (schema == null || schema.isBlank()) {
            return null;
        }
        TableSchemaInfo info = codec.schemaCodec().decode(schema);
        if (info == null) {
            LOG.warning("The cdc.schema header is broken, it is ignored: topic=" + message.getTopic());
        }
        return info;
    }

    /**
     * Renders the beginning of a payload for the log.
     *
     * @param value the payload
     * @return the preview, the control characters are replaced
     */
    private static String preview(byte[] value) {
        if (value == null || value.length == 0) {
            return "";
        }
        int n = Math.min(value.length, PREVIEW);
        String text = new String(value, 0, n, StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder(n);
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            sb.append(c < 0x20 || c == 0x7f ? '.' : c);
        }
        return value.length > n ? sb + "..." : sb.toString();
    }

    /**
     * Normalizes the name of the policy.
     *
     * @param value the configured value
     * @return {@code skip} or {@code block}; an unknown value falls back to {@code skip}
     */
    private static String normalize(String value) {
        if (value == null || value.isBlank()) {
            return "skip";
        }
        String v = value.trim().toLowerCase(Locale.ROOT);
        if ("block".equals(v)) {
            return "block";
        }
        if (!"skip".equals(v)) {
            LOG.warning("Unknown poison policy '" + value + "', the policy 'skip' is used");
        }
        return "skip";
    }

    /**
     * @return the number of the messages that were skipped because they could not be decoded
     */
    long poisoned() {
        return poisoned.get();
    }

    /**
     * @return the description of the last message that could not be decoded, empty when there was
     *         none
     */
    String lastPoison() {
        return lastPoison;
    }

    /**
     * @return the name of the policy, for the log
     */
    String policy() {
        return policy;
    }

    /**
     * @return whether the dead letter is enabled
     */
    boolean deadLetterEnabled() {
        return deadLetter.isEnabled();
    }
}
