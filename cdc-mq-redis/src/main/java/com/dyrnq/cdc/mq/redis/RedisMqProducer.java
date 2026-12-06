package com.dyrnq.cdc.mq.redis;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XAddParams;

/**
 * Redis Streams producer implementation.
 *
 * <p>Key configuration:
 * <ul>
 *     <li>the topic is the key of the stream, so the messages of a topic keep the order of
 *         the stream (a single stream is a single partition: the changes of one row can never
 *         overtake each other);</li>
 *     <li>the body of the message is the field {@code body}, the key of the message is the
 *         field {@code key} and every header becomes a field of its own, the same way the
 *         Kafka implementation puts them into the headers of the record;</li>
 *     <li>the topic is written into the registry of the topics (a sorted set), because Redis has
 *         no topic directory: the consumers that subscribe by a pattern read it from there;</li>
 *     <li>the messages of a batch are written with one pipeline, so that a batch costs one
 *         round trip instead of one per message - {@link #flush()} is where they are written,
 *         and the offset of the capture is only saved after it returns, so a message that was
 *         not written is replayed instead of being lost;</li>
 *     <li>the answers of the pipeline are checked one by one: the client does not throw the
 *         error of a command of a pipeline, it puts the exception into the list of the answers,
 *         so a failed XADD is only visible there.</li>
 *     <li><b>a message that Redis will never accept is told apart</b>: the credentials are
 *         refused, the key of the stream holds another type, the server is a read only replica.
 *         A retry cannot fix them, so they are reported as
 *         {@link UndeliverableMessageException} (with the message, so that the operator knows
 *         which record it is about) and the capture stops the delivery instead of retrying the
 *         batch for ever.</li>
 *     <li>the trimming of the streams is done after the write, and it never drops an entry that
 *         a consumer group has not consumed yet: the trimming of Redis does not know the pending
 *         list of the groups, so the bound of the trimming is the oldest entry that a group has
 *         not read yet (see {@link RedisTrim}). A stream that has no consumer group is not
 *         trimmed at all, because every one of its entries is still to be read. The check of the
 *         groups and the trimming are one atomic operation (a Lua script of Redis), so a
 *         consumer group that appears at the same moment does not lose the entries that it has
 *         to read.</li>
 * </ul>
 */
public class RedisMqProducer implements MqProducer {

    private static final Logger LOG = Logger.getLogger(RedisMqProducer.class.getName());

    /**
     * The field that holds the body of the message.
     */
    public static final String FIELD_BODY = "body";

    /**
     * The field that holds the key of the message.
     */
    public static final String FIELD_KEY = "key";

    /**
     * How often the entries that are too old are trimmed (milliseconds).
     */
    private static final long TRIM_INTERVAL_MS = 60_000L;

    private final JedisPool pool;

    private final RedisOptions options;

    /**
     * The messages that have not been written yet.
     */
    private final List<Pending> buffer = new ArrayList<>();

    /**
     * The moment of the last trimming by age.
     */
    private volatile long lastTrim = 0L;

    /**
     * The last warning of every stream, so that a warning that repeats itself is not logged
     * again.
     */
    private final Map<String, String> warnings = new LinkedHashMap<>();

    /**
     * @param options the options of the implementation
     */
    public RedisMqProducer(RedisOptions options) {
        this.options = options;
        this.pool = RedisClients.createPool(options);
        LOG.info("the Redis Streams producer is created: " + options.host() + ":" + options.port()
                + " db=" + options.database()
                + " tls=" + options.tls()
                + " keyPrefix=" + (options.keyPrefix().isEmpty() ? "-" : options.keyPrefix()));
    }

    @Override
    public void send(MqMessage message) {
        if (message == null || message.getTopic() == null) {
            throw new IllegalArgumentException("message/topic must not be null");
        }
        Map<String, String> fields = new LinkedHashMap<>();
        if (message.getHeaders() != null) {
            for (Map.Entry<String, String> e : message.getHeaders().entrySet()) {
                String name = e.getKey();
                if (name == null || name.isBlank()) {
                    continue;
                }
                fields.put(name, e.getValue() == null ? "" : e.getValue());
            }
        }
        byte[] value = message.getValue();
        fields.put(FIELD_BODY, value == null ? "" : new String(value, StandardCharsets.UTF_8));
        if (message.getKey() != null) {
            fields.put(FIELD_KEY, message.getKey());
        }
        buffer.add(new Pending(message, options.streamKey(message.getTopic()), fields));
    }

    @Override
    public void flush() {
        if (buffer.isEmpty()) {
            return;
        }
        List<Pending> pending = new ArrayList<>(buffer);
        // The buffer is emptied before the write: when the write fails, the caller replays the
        // whole batch, and the messages of the batch must not be written twice because of it.
        buffer.clear();
        try (Jedis jedis = pool.getResource()) {
            List<String> keys = streamKeys(pending);
            List<Object> responses;
            try (Pipeline pipeline = jedis.pipelined()) {
                register(jedis, pending);
                for (Pending p : pending) {
                    // The write carries no bound of the length: XADD would drop the entries
                    // that a consumer has not read yet (see trim()).
                    pipeline.xadd(p.key, XAddParams.xAddParams(), p.fields);
                }
                // The length of the streams is read in the same pipeline: a stream that is over
                // its limit holds the entries that were not consumed yet, and that has to be
                // visible.
                for (String key : keys) {
                    pipeline.xlen(key);
                }
                responses = pipeline.syncAndReturnAll();
            }
            // The answers of the XADD commands are checked first, and outside of the try below:
            // a message that was not written has to fail the batch, the offset of the capture
            // must not move past it.
            checkWrites(pending.size(), responses);
            try {
                Map<String, Long> lengths = lengths(keys, responses);
                trim(jedis, keys, lengths);
                checkLengths(keys, lengths);
            } catch (Exception e) {
                // The messages are written: a failure of the trimming must not make the batch
                // be written again.
                LOG.warning("failed to trim the streams: " + e.getMessage());
            }
        } catch (RedisWriteException e) {
            // A message of the pipeline was not written: the client of Redis puts the error of a
            // command into the list of the answers instead of throwing it, so the failure of the
            // server is found here.
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (RedisErrors.isPermanent(cause)) {
                // The server refused the message for good (the key of the stream holds another
                // type, the server is a replica): a retry cannot succeed, so the message is
                // named and the capture is told that it has to stop.
                throw new UndeliverableMessageException(
                        messageOf(pending, e.index()), RedisErrors.reasonOf(cause), cause);
            }
            throw new IllegalStateException("failed to write the messages into Redis: " + e.getMessage(), e);
        } catch (Exception e) {
            // The connection itself failed: the credentials are refused, the server is not there.
            if (RedisErrors.isPermanent(e)) {
                throw new UndeliverableMessageException(firstOf(pending), RedisErrors.reasonOf(e), e);
            }
            throw new IllegalStateException("failed to write the messages into Redis: " + e.getMessage(), e);
        }
    }

    /**
     * Checks the answers of the XADD commands of the pipeline.
     *
     * <p>The client of Redis does not throw the error of a command of a pipeline: it catches it
     * and puts the exception into the list of the answers. A failed XADD is therefore invisible
     * unless the answers are looked at (a stream key that holds another type answers
     * WRONGTYPE). The message was not written, so the batch has to fail: the publisher retries
     * it and the offset of the capture stays behind it.
     *
     * @param expected  the number of the XADD commands of the pipeline
     * @param responses the answers of the pipeline (the XADD answers come first)
     * @throws RedisWriteException when a message was not written
     */
    static void checkWrites(int expected, List<Object> responses) {
        int answered = responses == null ? 0 : responses.size();
        if (answered < expected) {
            throw new RedisWriteException(
                    "the pipeline answered " + answered + " time(s), but " + expected
                            + " message(s) were written: a message was not written into Redis",
                    -1,
                    null);
        }
        for (int i = 0; i < expected; i++) {
            Object response = responses.get(i);
            if (response instanceof Exception) {
                Exception cause = (Exception) response;
                throw new RedisWriteException(
                        "the message " + (i + 1) + " of " + expected + " was not written into Redis: "
                                + cause.getMessage(),
                        i,
                        cause);
            }
            if (!(response instanceof StreamEntryID)) {
                throw new RedisWriteException(
                        "the message " + (i + 1) + " of " + expected
                                + " was not written into Redis: the answer is not the id of an entry: " + response,
                        i,
                        null);
            }
        }
    }

    /**
     * The message of the batch that was not written.
     *
     * @param pending the messages of the batch
     * @param index   the index of the message that was not written
     * @return the message, the first one of the batch when the index is not known
     */
    private static MqMessage messageOf(List<Pending> pending, int index) {
        if (index >= 0 && index < pending.size()) {
            return pending.get(index).message;
        }
        return firstOf(pending);
    }

    /**
     * The first message of a batch.
     *
     * <p>It is the message that is named when the failure is not about one message in particular
     * (the connection failed, the credentials are refused).
     *
     * @param pending the messages of the batch
     * @return the message, {@code null} when the batch is empty
     */
    private static MqMessage firstOf(List<Pending> pending) {
        return pending.isEmpty() ? null : pending.get(0).message;
    }

    @Override
    public void close() {
        try {
            flush();
        } catch (Exception e) {
            LOG.warning("failed to write the pending messages into Redis: " + e.getMessage());
        }
        pool.close();
    }

    /**
     * Write the topics of the batch into the registry of the topics.
     *
     * <p>The registry is written on every batch, not only when a topic shows up for the first
     * time: the score of a topic is the time of its last message, and that is what the cleanup of
     * the registry is based on.
     *
     * @param jedis the connection
     * @param pending the messages of the batch
     */
    private void register(Jedis jedis, List<Pending> pending) {
        Set<String> topics = new LinkedHashSet<>();
        for (Pending p : pending) {
            topics.add(options.topicOf(p.key));
        }
        RedisRegistry.publish(jedis, options.registryKey(), topics);
    }

    /**
     * @param pending the messages of the batch
     * @return the streams of the batch, in the order they appear
     */
    private List<String> streamKeys(List<Pending> pending) {
        Set<String> keys = new LinkedHashSet<>();
        for (Pending p : pending) {
            keys.add(p.key);
        }
        return new ArrayList<>(keys);
    }

    /**
     * Reads the length of the streams out of the answers of the pipeline.
     *
     * @param keys      the streams of the batch
     * @param responses the answers of the pipeline (the lengths are the last ones)
     * @return the length of every stream of the batch
     */
    private Map<String, Long> lengths(List<String> keys, List<Object> responses) {
        Map<String, Long> lengths = new LinkedHashMap<>();
        if (responses == null || responses.size() < keys.size()) {
            return lengths;
        }
        int offset = responses.size() - keys.size();
        for (int i = 0; i < keys.size(); i++) {
            Object response = responses.get(offset + i);
            if (response instanceof Long) {
                lengths.put(keys.get(i), (Long) response);
            }
        }
        return lengths;
    }

    /**
     * Warns when a stream is close to its limit.
     *
     * <p>A stream that is over its limit holds the entries that a consumer has not read yet:
     * they are kept, because a message that is lost without a trace is worse than a stream that
     * is too long. The warning tells the operator that the sink is behind.
     *
     * @param keys    the streams of the batch
     * @param lengths the length of the streams, after the trimming
     */
    private void checkLengths(List<String> keys, Map<String, Long> lengths) {
        long maxLen = options.maxLen();
        if (maxLen <= 0) {
            // the streams are not trimmed by their length: there is no limit to reach
            return;
        }
        for (String key : keys) {
            Long length = lengths.get(key);
            if (length == null) {
                continue;
            }
            if (length > maxLen) {
                warn(
                        key,
                        Level.SEVERE,
                        "the stream " + key + " holds more entries than its maximum of " + maxLen
                                + ": the entries that a consumer has not read yet are kept, the cap cannot be honored"
                                + " until it catches up");
            } else if (length * 5 > maxLen * 4) {
                warn(
                        key,
                        Level.WARNING,
                        "the stream " + key + " holds more than 80% of its maximum of " + maxLen
                                + " entries: the entries that were consumed are dropped when it grows");
            } else {
                // the stream is far from its limit: the warning of the last time is not repeated
                forget(key);
            }
        }
    }

    /**
     * Trims the streams of the batch.
     *
     * <p>The trimming of Redis does not know the consumer groups: it drops the entries of the
     * head of the stream, and the entries that were delivered but not acknowledged are in the
     * stream like the others. The bound of the trimming is therefore the id of the oldest entry
     * that a consumer group has not consumed yet: the entries before it are consumed by every
     * group, so they can be dropped, and the entries that are still to be read are kept.
     *
     * <p>The cap of the length is therefore not always honored: a sink that is behind holds
     * entries that cannot be dropped without losing messages. The producer says so instead of
     * dropping them.
     *
     * <p>A stream that has no consumer group is not trimmed at all: nobody has read its entries,
     * so they are all still to be read, and the trimming waits for a group.
     *
     * <p>The check of the consumer groups and the trimming itself are one atomic operation (a
     * Lua script of Redis): the groups are read again inside it, and the trimming is skipped
     * when the stream changed under the check. A sink that starts at the same moment as the
     * trimming (a consumer group that reads from the first entry) therefore keeps the messages
     * that it has to read.
     *
     * <p>The trimming by age needs Redis 6.2 or newer (the {@code MINID} of {@code XTRIM}); an
     * older server answers with an error, which is logged and ignored. It happens at most once a
     * minute, it is not a job of every batch. The cap of the length is applied as soon as a
     * stream is over it.
     *
     * @param jedis   the connection
     * @param keys    the streams of the batch
     * @param lengths the length of the streams, updated with the length that is left
     */
    private void trim(Jedis jedis, List<String> keys, Map<String, Long> lengths) {
        long maxLen = options.maxLen();
        long ageSeconds = options.maxLenAgeSeconds();
        if (maxLen <= 0 && ageSeconds <= 0) {
            return;
        }
        long now = System.currentTimeMillis();
        boolean byAge = ageSeconds > 0 && now - lastTrim >= TRIM_INTERVAL_MS;
        if (byAge) {
            lastTrim = now;
        }
        for (String key : keys) {
            Long length = lengths.get(key);
            boolean overCap = maxLen > 0 && length != null && length > maxLen;
            if (!overCap && !byAge) {
                continue;
            }
            try {
                lengths.put(key, trimOne(jedis, key, maxLen, ageSeconds, now));
            } catch (Exception e) {
                LOG.warning("failed to trim the stream " + key + ": " + e.getMessage());
            }
        }
    }

    /**
     * Trims one stream.
     *
     * <p>The check of the consumer groups and the trimming are one atomic operation (a Lua script
     * of Redis, see {@link RedisTrim}): the groups are read again inside it, and the trimming is
     * skipped when the stream changed under the check. A sink that starts at the same moment
     * (a consumer group that reads from the first entry) keeps the messages that it has to read.
     *
     * @param jedis      the connection
     * @param key        the stream
     * @param maxLen     the maximum length of the stream, 0 when it is not trimmed by its length
     * @param ageSeconds how long an entry is kept, 0 when it is not trimmed by its age
     * @param now        the current time (epoch millis)
     * @return the number of the entries that are left
     */
    private long trimOne(Jedis jedis, String key, long maxLen, long ageSeconds, long now) {
        // the consumer groups of the stream: what the trimming may drop depends on them
        Map<String, String> groups = RedisTrim.groups(jedis, key);
        if (groups.isEmpty()) {
            // the stream does not exist, or no consumer group has read it: every entry of it is
            // still to be read, so none of them is dropped, neither by length nor by age
            return jedis.xlen(key);
        }
        return RedisTrim.trim(jedis, key, groups, maxLen, ageSeconds, now);
    }

    /**
     * Logs a warning about a stream, once per state.
     *
     * <p>A warning that repeats itself is not logged again: the state of a stream that is over
     * its limit does not change from one batch to the next, and the log would be flooded.
     *
     * @param key     the stream
     * @param level   the level of the warning
     * @param message the warning
     */
    private void warn(String key, Level level, String message) {
        synchronized (warnings) {
            if (message.equals(warnings.get(key))) {
                return;
            }
            warnings.put(key, message);
        }
        LOG.log(level, message);
    }

    /**
     * @param key the stream
     */
    private void forget(String key) {
        synchronized (warnings) {
            warnings.remove(key);
        }
    }

    /**
     * @return the options of the implementation
     */
    public RedisOptions options() {
        return options;
    }

    /**
     * A message that waits for its write.
     */
    private static final class Pending {

        /**
         * The message itself: a message that will never be delivered has to be named (the topic,
         * the key), so that the operator knows what has to be repaired.
         */
        private final MqMessage message;

        private final String key;

        private final Map<String, String> fields;

        Pending(MqMessage message, String key, Map<String, String> fields) {
            this.message = message;
            this.key = key;
            this.fields = fields;
        }
    }
}
