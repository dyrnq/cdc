package com.dyrnq.cdc.mq.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqMessage;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Tests of the Redis Streams implementation against a real Redis.
 *
 * <p>They need a Redis on 127.0.0.1:6379; when it is unavailable the tests are skipped.
 */
class RedisMqIntegrationTest {

    private static final String HOST = "127.0.0.1";

    private static final int PORT = 6379;

    private static final String TOPIC = "flink.demo.t_order";

    /**
     * A prefix of its own, so that the test does not touch the streams of a running capture.
     */
    private static String prefix;

    private static boolean available;

    @BeforeAll
    static void setUp() {
        available = reachable();
        prefix = "cdc-test:" + UUID.randomUUID().toString().substring(0, 8) + ":";
    }

    @AfterAll
    static void tearDown() {
        if (!available) {
            return;
        }
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.del(prefix + TOPIC);
            jedis.del(prefix + RedisOptions.TOPIC_REGISTRY);
        }
    }

    @BeforeEach
    void emptyTheStream() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");
        // every test starts with an empty stream, so that the messages of a test do not show up
        // in the next one
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.del(prefix + TOPIC);
            jedis.del(prefix + RedisOptions.TOPIC_REGISTRY);
        }
    }

    @Test
    @DisplayName("a message survives the way through the stream")
    void aMessageSurvivesTheWayThroughTheStream() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setKey("42");
            message.setValue("{\"op\":0,\"order_no\":\"A-1\"}".getBytes(StandardCharsets.UTF_8));
            message.setHeaders(Map.of("cdc.db", "demo", "cdc.table", "t_order"));
            producer.send(message);
            producer.flush();
        }

        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribeByPattern("^flink\\..*");
            List<MqMessage> batch = consumer.poll(Duration.ofMillis(2000));

            assertEquals(1, batch.size(), "the message was not delivered");
            MqMessage received = batch.get(0);
            assertEquals(TOPIC, received.getTopic());
            assertEquals("42", received.getKey());
            assertEquals("{\"op\":0,\"order_no\":\"A-1\"}", new String(received.getValue(), StandardCharsets.UTF_8));
            assertEquals("demo", received.getHeaders().get("cdc.db"));
            assertEquals("t_order", received.getHeaders().get("cdc.table"));
        }
    }

    @Test
    @DisplayName("the order of the messages of a topic is preserved")
    void theOrderIsPreserved() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            for (int i = 0; i < 5; i++) {
                MqMessage message = new MqMessage();
                message.setTopic(TOPIC);
                message.setKey(String.valueOf(i));
                message.setValue(("{\"n\":" + i + "}").getBytes(StandardCharsets.UTF_8));
                producer.send(message);
            }
            producer.flush();
        }

        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            List<String> keys = new ArrayList<>();
            List<MqMessage> batch = consumer.poll(Duration.ofMillis(2000));
            assertFalse(batch.isEmpty(), "the batch is empty");
            for (MqMessage message : batch) {
                keys.add(message.getKey());
            }
            assertEquals(List.of("0", "1", "2", "3", "4"), keys);

            // the batch is acknowledged: it is not delivered again
            consumer.commit();
            assertTrue(consumer.poll(Duration.ofMillis(500)).isEmpty(), "the batch was delivered twice");
        }
    }

    @Test
    @DisplayName("the position is only committed when the sink says so")
    void thePositionIsOnlyCommittedWhenTheSinkSaysSo() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            assertFalse(consumer.poll(Duration.ofMillis(2000)).isEmpty());

            assertTrue(consumer.committedPositions().isEmpty(), "the position was committed before it should be");
            consumer.commit();
            Map<String, String> positions = consumer.committedPositions();
            assertFalse(positions.isEmpty(), "the position was not committed");
            assertNotNull(positions.get(TOPIC), "the position of the topic is missing");
            assertTrue(
                    positions.get(TOPIC).matches("\\d+-\\d+"),
                    "the position of a stream is the id of its entry: " + positions.get(TOPIC));

            // the Redis Streams have no offset: a number that looks like one would be a lie
            assertTrue(consumer.committedOffsets().isEmpty(), "the Redis Streams have no offset");

            // the batch has been acknowledged: it is not delivered again
            assertTrue(consumer.poll(Duration.ofMillis(500)).isEmpty(), "the batch was delivered twice");
        }
    }

    @Test
    @DisplayName("the pending entries are the ones that were delivered but not acknowledged")
    void thePendingEntriesAreCounted() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            assertFalse(consumer.poll(Duration.ofMillis(2000)).isEmpty());

            Map<String, Long> pending = consumer.pendingMessages();
            assertEquals(1L, pending.getOrDefault(TOPIC, 0L), "the entry that was not acknowledged is pending");

            consumer.commit();
            assertEquals(0L, consumer.pendingMessages().getOrDefault(TOPIC, 0L), "the entry was acknowledged");
        }
    }

    @Test
    @DisplayName("a batch that was not committed is delivered again")
    void anUncommittedBatchIsDeliveredAgain() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setKey("uncommitted");
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (RedisMqConsumer first = new RedisMqConsumer(options, "test-group", "consumer-1")) {
            first.subscribe(List.of(TOPIC));
            assertFalse(first.poll(Duration.ofMillis(2000)).isEmpty());
            // the crash: the batch is not committed, it stays in the pending list

            // the same consumer reads its own pending entries first
            List<MqMessage> replayed = first.poll(Duration.ofMillis(1000));
            assertEquals(1, replayed.size(), "the uncommitted batch was not delivered again");
            assertEquals("uncommitted", replayed.get(0).getKey());
        }
    }

    @Test
    @DisplayName("the pending entries of a consumer that died are claimed by the next one")
    void thePendingEntriesOfADeadConsumerAreClaimed() throws Exception {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of("claim-min-idle-ms", "100"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setKey("orphan");
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (RedisMqConsumer dead = new RedisMqConsumer(options, "test-group", "consumer-dead")) {
            dead.subscribe(List.of(TOPIC));
            assertFalse(dead.poll(Duration.ofMillis(2000)).isEmpty());
            // the process dies here: the entry stays in the pending list of the dead consumer
        }

        Thread.sleep(300L);
        try (RedisMqConsumer survivor = new RedisMqConsumer(options, "test-group", "consumer-survivor")) {
            survivor.subscribe(List.of(TOPIC));
            // the refresh claims the entries that have been idle for too long
            survivor.refresh();
            List<MqMessage> claimed = survivor.poll(Duration.ofMillis(2000));
            assertEquals(1, claimed.size(), "the orphan entry was not claimed");
            assertEquals("orphan", claimed.get(0).getKey());
        }
    }

    @Test
    @DisplayName("the published topics are registered, so that a consumer can find them")
    void thePublishedTopicsAreRegistered() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            assertNotNull(jedis.zscore(prefix + RedisOptions.TOPIC_REGISTRY, TOPIC), "the topic was not registered");
        }
    }

    @Test
    @DisplayName("a topic that is not published any more leaves the registry")
    void aTopicThatIsNotPublishedAnyMoreLeavesTheRegistry() throws Exception {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // a window of a second, so that the test does not have to wait a week
        RedisOptions options = options(Map.of("registry-ttl-seconds", "1"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribeByPattern("^flink\\..*");
            assertTrue(consumer.subscribedTopics().contains(TOPIC), "the topic was not subscribed");

            // the topic is not published any more: it leaves the registry and its subscription
            // is dropped, so that neither the registry nor the list of the subscribed streams
            // grows with every table that ever existed
            Thread.sleep(1_100L);
            consumer.refresh();
            assertFalse(consumer.subscribedTopics().contains(TOPIC), "the topic did not leave the subscription");
        }
    }

    @Test
    @DisplayName("the registry of an older installation (a set) is converted")
    void theRegistryOfAnOlderInstallationIsConverted() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // the registry of the versions before the cleanup was a plain set
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.sadd(prefix + RedisOptions.TOPIC_REGISTRY, TOPIC);
        }

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            assertEquals("zset", jedis.type(prefix + RedisOptions.TOPIC_REGISTRY), "the registry was not converted");
            assertNotNull(
                    jedis.zscore(prefix + RedisOptions.TOPIC_REGISTRY, TOPIC), "the topic was lost by the conversion");
        }
    }

    private static RedisOptions options(Map<String, String> extra) {
        Map<String, String> values = new java.util.HashMap<>(extra);
        values.put("host", HOST);
        values.put("port", String.valueOf(PORT));
        values.put("key-prefix", prefix);
        return new RedisOptions(SpiOptions.of(values));
    }

    private static JedisPool pool() {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(4);
        return new JedisPool(config, HOST, PORT);
    }

    private static boolean reachable() {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(HOST, PORT), 500);
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
