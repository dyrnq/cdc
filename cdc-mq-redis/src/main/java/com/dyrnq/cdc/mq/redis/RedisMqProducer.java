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
 *         not written is replayed instead of being lost.</li>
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

    private final JedisPool pool;

    private final RedisOptions options;

    /**
     * The messages that have not been written yet.
     */
    private final List<Pending> buffer = new ArrayList<>();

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
        try (Jedis jedis = pool.getResource();
                Pipeline pipeline = jedis.pipelined()) {
            register(jedis, pending);
            XAddParams params = addParams();
            for (Pending p : pending) {
                pipeline.xadd(p.key, params, p.fields);
            }
            pipeline.sync();
        } catch (Exception e) {
            throw new IllegalStateException("failed to write the messages into Redis: " + e.getMessage(), e);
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
