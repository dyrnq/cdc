package com.dyrnq.cdc.mq.redis;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Logger;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XAddParams;
import redis.clients.jedis.params.XTrimParams;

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
        buffer.add(new Pending(options.streamKey(message.getTopic()), fields));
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
                XAddParams params = addParams();
                for (Pending p : pending) {
                    pipeline.xadd(p.key, params, p.fields);
                }
                // The length of the streams is read in the same pipeline: a stream that is over
                // its limit drops the entries that were not consumed yet, and that has to be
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
                checkLengths(keys, responses);
                trimByAge(jedis, keys);
            } catch (Exception e) {
                // The messages are written: a failure of the checks must not make the batch be
                // written again.
                LOG.warning("failed to check the length of the streams: " + e.getMessage());
            }
        } catch (Exception e) {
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
     * @throws IllegalStateException when a message was not written
     */
    static void checkWrites(int expected, List<Object> responses) {
        int answered = responses == null ? 0 : responses.size();
        if (answered < expected) {
            throw new IllegalStateException("the pipeline answered " + answered + " time(s), but " + expected
                    + " message(s) were written: a message was not written into Redis");
        }
        for (int i = 0; i < expected; i++) {
            Object response = responses.get(i);
            if (response instanceof Exception) {
                Exception cause = (Exception) response;
                throw new IllegalStateException(
                        "the message " + (i + 1) + " of " + expected + " was not written into Redis: "
                                + cause.getMessage(),
                        cause);
            }
            if (!(response instanceof StreamEntryID)) {
                throw new IllegalStateException("the message " + (i + 1) + " of " + expected
                        + " was not written into Redis: the answer is not the id of an entry: " + response);
            }
        }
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
     * @return the parameters of the write, they carry the trimming of the stream
     */
    private XAddParams addParams() {
        XAddParams params = XAddParams.xAddParams();
        long maxLen = options.maxLen();
        if (maxLen > 0) {
            params.maxLen(maxLen).approximateTrimming();
        }
        return params;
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
     * Warns when a stream is close to its limit.
     *
     * <p>A stream that is over its limit drops the entries of its head, and the entries that were
     * not consumed yet are among them: the messages of a sink that is behind are lost without a
     * trace. The warning is the only sign the operator gets, so it is loud.
     *
     * @param keys      the streams of the batch
     * @param responses the answers of the pipeline (the lengths are the last ones)
     */
    private void checkLengths(List<String> keys, List<Object> responses) {
        long maxLen = options.maxLen();
        if (maxLen <= 0 || responses == null || responses.size() < keys.size()) {
            // the streams are not trimmed: there is no limit to reach
            return;
        }
        int offset = responses.size() - keys.size();
        for (int i = 0; i < keys.size(); i++) {
            Object response = responses.get(offset + i);
            if (!(response instanceof Long)) {
                continue;
            }
            long length = (Long) response;
            if (length > maxLen) {
                LOG.severe("the stream " + keys.get(i) + " holds " + length + " entries, more than its maximum of "
                        + maxLen + ": the oldest entries are dropped and the ones that were not consumed yet are"
                        + " among them");
            } else if (length * 5 > maxLen * 4) {
                LOG.warning("the stream " + keys.get(i) + " holds " + length + " entries, more than 80% of its maximum"
                        + " of " + maxLen + ": the entries that were not consumed yet are dropped when it is full");
            }
        }
    }

    /**
     * Trims the entries that are older than the configured age.
     *
     * <p>The trimming by age is the safe one: it drops the entries of a window that is old
     * enough, not the ones of a sink that is catching up. It needs Redis 6.2 or newer (the
     * {@code MINID} of {@code XTRIM}); an older server answers with an error, which is logged
     * and ignored. The trimming happens at most once a minute, it is not a job of every batch.
     *
     * @param jedis the connection
     * @param keys  the streams of the batch
     */
    private void trimByAge(Jedis jedis, List<String> keys) {
        long ageSeconds = options.maxLenAgeSeconds();
        if (ageSeconds <= 0) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastTrim < TRIM_INTERVAL_MS) {
            return;
        }
        lastTrim = now;
        String minId = (now - ageSeconds * 1000L) + "-0";
        for (String key : keys) {
            try {
                jedis.xtrim(key, XTrimParams.xTrimParams().minId(minId));
            } catch (Exception e) {
                LOG.warning("failed to trim the entries that are older than " + ageSeconds + "s of the stream " + key
                        + ": " + e.getMessage());
                return;
            }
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

        private final String key;

        private final Map<String, String> fields;

        Pending(String key, Map<String, String> fields) {
            this.key = key;
            this.fields = fields;
        }
    }
}
