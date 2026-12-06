package com.dyrnq.cdc.mq.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XAddParams;
import redis.clients.jedis.params.XPendingParams;
import redis.clients.jedis.resps.StreamConsumerInfo;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.resps.StreamGroupInfo;
import redis.clients.jedis.resps.StreamPendingEntry;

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

            // the message is read and acknowledged: the stream holds nothing that has to be read
            // any more
            assertFalse(consumer.poll(Duration.ofMillis(2000)).isEmpty(), "the message was not delivered");
            consumer.commit();

            // the topic is not published any more: it leaves the registry and its subscription
            // is dropped, so that neither the registry nor the list of the subscribed streams
            // grows with every table that ever existed
            Thread.sleep(1_100L);
            consumer.refresh();
            assertFalse(consumer.subscribedTopics().contains(TOPIC), "the topic did not leave the subscription");
        }
    }

    @Test
    @DisplayName("a topic that has entries that were never delivered keeps its subscription")
    void aTopicThatHasUndeliveredEntriesKeepsItsSubscription() throws Exception {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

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

            // The message is not read: it waits in the stream, and it is not in the pending list
            // of the group. The subscription has to stay, otherwise the message is never read
            // and the change of the source is lost.
            Thread.sleep(1_100L);
            consumer.refresh();
            assertTrue(
                    consumer.subscribedTopics().contains(TOPIC),
                    "the subscription of a topic that has entries to read was dropped");
        }
    }

    @Test
    @DisplayName("a topic whose stream is ahead of its group keeps its subscription")
    void aTopicThatIsAheadOfItsGroupKeepsItsSubscription() throws Exception {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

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
            // the first message is read and acknowledged: the pending list of the group is empty
            assertFalse(consumer.poll(Duration.ofMillis(2000)).isEmpty(), "the message was not delivered");
            consumer.commit();
            assertEquals(0L, consumer.pendingMessages().getOrDefault(TOPIC, 0L), "the entry was not acknowledged");

            // An entry that is written by hand: the topic is not published any more, so it stays
            // out of the registry. The end of the stream is ahead of the last id the group
            // delivered.
            try (JedisPool pool = pool();
                    Jedis jedis = pool.getResource()) {
                jedis.xadd(prefix + TOPIC, StreamEntryID.NEW_ENTRY, Map.of(RedisMqProducer.FIELD_BODY, "{\"op\":1}"));
            }

            Thread.sleep(1_100L);
            consumer.refresh();
            assertTrue(
                    consumer.subscribedTopics().contains(TOPIC),
                    "the subscription was dropped while the stream held entries that were never delivered");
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

    @Test
    @DisplayName("a stream key of the wrong type is a message that will never be delivered")
    void aStreamKeyOfTheWrongTypeFailsTheBatch() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // the key of the stream holds a string: the XADD of the pipeline answers WRONGTYPE, and
        // the client of Redis puts the error into the list of the answers instead of throwing it
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.set(prefix + TOPIC, "not a stream");
        }

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setKey("42");
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            // the message was not written, and no retry will write it: the capture has to stop
            // instead of retrying the batch for ever
            UndeliverableMessageException e = assertThrows(UndeliverableMessageException.class, producer::flush);
            assertTrue(e.getMessage().contains("WRONGTYPE"), e.getMessage());
            assertEquals(TOPIC, e.topic(), "the topic of the message is missing");
            assertEquals("42", e.key(), "the key of the message is missing");
        }
    }

    @Test
    @DisplayName("the streams are not trimmed by default")
    void theStreamsAreNotTrimmedByDefault() {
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

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            assertEquals(5L, jedis.xlen(prefix + TOPIC), "the entries of the stream were trimmed");
        }
    }

    @Test
    @DisplayName("a stream that no consumer group has read is not trimmed")
    void aStreamThatNoConsumerGroupHasReadIsNotTrimmed() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // a small cap, and no consumer group at all: the entries of the stream have not been read
        // by anybody, so none of them may be dropped
        RedisOptions options = options(Map.of("maxlen", "3"));
        LogRecorder recorder = new LogRecorder();
        Logger logger = Logger.getLogger(RedisMqProducer.class.getName());
        logger.addHandler(recorder);
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            for (int i = 0; i < 300; i++) {
                MqMessage message = new MqMessage();
                message.setTopic(TOPIC);
                message.setKey(String.valueOf(i));
                message.setValue(("{\"n\":" + i + "}").getBytes(StandardCharsets.UTF_8));
                producer.send(message);
            }
            producer.flush();
        } finally {
            logger.removeHandler(recorder);
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            assertEquals(300L, jedis.xlen(prefix + TOPIC), "the entries that no consumer group has read were trimmed");
        }
        assertTrue(
                recorder.warnsAbout(prefix + TOPIC),
                "the producer did not warn about the length of the stream: " + recorder.records());

        // a consumer group that starts at the first entry reads every one of them
        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            List<MqMessage> batch = consumer.poll(Duration.ofMillis(2000));
            assertEquals(300, batch.size(), "the messages that were trimmed are not readable any more");
        }
    }

    @Test
    @DisplayName("a stream that no consumer group has read is not trimmed by age")
    void aStreamThatNoConsumerGroupHasReadIsNotTrimmedByAge() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // an entry of two hours ago, written by hand: the producer never writes an old entry
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.xadd(
                    prefix + TOPIC,
                    new StreamEntryID(System.currentTimeMillis() - 7_200_000L, 0),
                    Map.of(RedisMqProducer.FIELD_BODY, "old"));
        }

        // the entries are kept for an hour, and no consumer group has read them
        RedisOptions options = options(Map.of("maxlen-age-seconds", "3600"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("new", "{\"op\":0}"));
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(2, entries.size(), "the entry that no consumer group has read was trimmed: " + entries);
            assertEquals("old", entries.get(0).getFields().get(RedisMqProducer.FIELD_BODY));
        }
    }

    @Test
    @DisplayName("a stream whose consumer group was deleted is not trimmed")
    void aStreamWhoseConsumerGroupWasDeletedIsNotTrimmed() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // a consumer group on the stream
        RedisOptions options = options(Map.of("maxlen", "3"));
        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
        }

        // the group is deleted: the stream has no consumer group any more
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.xgroupDestroy(prefix + TOPIC, "test-group");
        }

        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            for (int i = 0; i < 10; i++) {
                producer.send(message("k" + i, "{\"op\":0}"));
            }
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            assertEquals(
                    10L, jedis.xlen(prefix + TOPIC), "the entries of a stream that has no consumer group were trimmed");
        }
    }

    @Test
    @DisplayName("a stream that does not exist is not trimmed")
    void aStreamThatDoesNotExistIsNotTrimmed() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            Map<String, String> groups = RedisTrim.groups(jedis, prefix + "no-such-stream");
            assertTrue(groups.isEmpty(), "the groups of a stream that does not exist are not empty");
            assertEquals(
                    0L,
                    RedisTrim.trim(jedis, prefix + "no-such-stream", groups, 1, 0, System.currentTimeMillis()),
                    "a stream that does not exist was trimmed");
        }
    }

    @Test
    @DisplayName("the entries that a consumer group has read are trimmed")
    void theEntriesThatAConsumerGroupHasReadAreTrimmed() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // a cap of one entry: the stream is over its cap as soon as the second entry is written
        RedisOptions options = options(Map.of("maxlen", "1"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("first", "{\"op\":0}"));
            producer.flush();
        }

        // the consumer reads the entry and acknowledges it
        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            assertEquals(1, consumer.poll(Duration.ofMillis(2000)).size(), "the message was not delivered");
            consumer.commit();
        }

        // the producer writes again: the entry that was consumed is dropped
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("second", "{\"op\":0}"));
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(1, entries.size(), "the entry that was consumed was not trimmed: " + entries);
            assertEquals("second", entries.get(0).getFields().get(RedisMqProducer.FIELD_KEY));
        }
    }

    @Test
    @DisplayName("the bound of a stream that every consumer group has read is everything")
    void theBoundOfAStreamThatEveryConsumerGroupHasReadIsEverything() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        StreamEntryID id;
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.xadd(prefix + TOPIC, XAddParams.xAddParams(), Map.of(RedisMqProducer.FIELD_BODY, "one"));
            id = jedis.xadd(prefix + TOPIC, XAddParams.xAddParams(), Map.of(RedisMqProducer.FIELD_BODY, "two"));
            // a consumer group that starts at the entry of the stream: it has read everything
            jedis.xgroupCreate(prefix + TOPIC, "test-group", id, true);
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            Map<String, String> groups = RedisTrim.groups(jedis, prefix + TOPIC);
            assertEquals(1, groups.size(), "the consumer group of the stream is missing");
            // every group has read everything: the entries may be dropped, up to the cap
            assertEquals(
                    1L,
                    RedisTrim.trim(jedis, prefix + TOPIC, groups, 1, 0, System.currentTimeMillis()),
                    "the entries that every consumer group has read were not trimmed");
            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(1, entries.size(), "the stream holds more entries than its cap: " + entries);
            assertEquals("two", entries.get(0).getFields().get(RedisMqProducer.FIELD_BODY));
        }
    }

    @Test
    @DisplayName("a consumer group that appears between the check and the trimming keeps the entries")
    void aConsumerGroupThatAppearsBetweenTheCheckAndTheTrimming() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // two entries in the stream, and a consumer group that has read both of them
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.xadd(prefix + TOPIC, XAddParams.xAddParams(), Map.of(RedisMqProducer.FIELD_BODY, "first"));
            StreamEntryID id =
                    jedis.xadd(prefix + TOPIC, XAddParams.xAddParams(), Map.of(RedisMqProducer.FIELD_BODY, "second"));
            jedis.xgroupCreate(prefix + TOPIC, "test-group", id, true);
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            // the check of the producer: the group has read everything
            Map<String, String> groups = RedisTrim.groups(jedis, prefix + TOPIC);
            assertEquals(1, groups.size(), "the consumer group of the stream is missing");

            // A new sink starts in the window between the check and the trimming: its group
            // reads from the first entry, so it has to read both of them.
            jedis.xgroupCreate(prefix + TOPIC, "late-group", new StreamEntryID(0, 0), true);

            // The trimming: the entries that the new group has to read must not be dropped. The
            // check and the trimming are one atomic operation, so the group that appeared is
            // seen by the trimming.
            long left = RedisTrim.trim(jedis, prefix + TOPIC, groups, 1, 0, System.currentTimeMillis());
            assertEquals(2L, left, "the entries that the new consumer group has to read were trimmed");

            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(2, entries.size(), "the entries of the stream are gone: " + entries);
            assertEquals("first", entries.get(0).getFields().get(RedisMqProducer.FIELD_BODY));
            assertEquals("second", entries.get(1).getFields().get(RedisMqProducer.FIELD_BODY));

            // the new group has not received anything: it reads both of them
            StreamGroupInfo group = jedis.xinfoGroups(prefix + TOPIC).stream()
                    .filter(g -> "late-group".equals(g.getName()))
                    .findFirst()
                    .orElseThrow();
            assertEquals(
                    new StreamEntryID(0, 0),
                    group.getLastDeliveredId(),
                    "the new consumer group received the entries that it had to read");
        }
    }

    @Test
    @DisplayName("a message that is written between the check and the trimming is not trimmed")
    void aMessageThatIsWrittenBetweenTheCheckAndTheTrimming() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // two entries in the stream, and a consumer group that has read both of them
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.xadd(prefix + TOPIC, XAddParams.xAddParams(), Map.of(RedisMqProducer.FIELD_BODY, "first"));
            StreamEntryID id =
                    jedis.xadd(prefix + TOPIC, XAddParams.xAddParams(), Map.of(RedisMqProducer.FIELD_BODY, "second"));
            jedis.xgroupCreate(prefix + TOPIC, "test-group", id, true);
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            // the check of the producer
            Map<String, String> groups = RedisTrim.groups(jedis, prefix + TOPIC);

            // a message is written in the window between the check and the trimming
            jedis.xadd(prefix + TOPIC, XAddParams.xAddParams(), Map.of(RedisMqProducer.FIELD_BODY, "third"));

            // the trimming drops the entries that the group has read, and keeps the ones that
            // it has not: the message that was just written is one of them
            RedisTrim.trim(jedis, prefix + TOPIC, groups, 2, 0, System.currentTimeMillis());

            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(1, entries.size(), "the stream does not hold the entries that it should: " + entries);
            assertEquals(
                    "third",
                    entries.get(0).getFields().get(RedisMqProducer.FIELD_BODY),
                    "the message that was written between the check and the trimming was trimmed");
        }
    }

    @Test
    @DisplayName("the entries that are too old are trimmed")
    void theEntriesThatAreTooOldAreTrimmed() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // an entry of two hours ago, written by hand: the producer never writes an old entry
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.xadd(
                    prefix + TOPIC,
                    new StreamEntryID(System.currentTimeMillis() - 7_200_000L, 0),
                    Map.of("body", "old"));
        }

        // the entries are kept for an hour
        RedisOptions options = options(Map.of("maxlen-age-seconds", "3600"));

        // a consumer group reads the old entry and acknowledges it: it has been consumed
        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            assertEquals(1, consumer.poll(Duration.ofMillis(2000)).size(), "the entry was not delivered");
            consumer.commit();
        }

        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            MqMessage message = new MqMessage();
            message.setTopic(TOPIC);
            message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
            producer.send(message);
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(1, entries.size(), "the entry that was too old was not trimmed: " + entries);
            assertEquals("{\"op\":0}", entries.get(0).getFields().get("body"));
        }
    }

    @Test
    @DisplayName("the entries that were delivered but not acknowledged are not trimmed")
    void thePendingEntriesAreNotTrimmed() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // a cap of one entry: the stream is over its cap as soon as the second entry is written
        RedisOptions options = options(Map.of("maxlen", "1"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("pending", "{\"op\":0}"));
            producer.flush();
        }

        // the entry is delivered but not acknowledged: it is pending
        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            assertFalse(consumer.poll(Duration.ofMillis(2000)).isEmpty(), "the message was not delivered");
            // the batch is not committed: the entry stays in the pending list of the group
        }

        // the producer writes again: the stream is over its cap and has to be trimmed
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("second", "{\"op\":0}"));
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(2, entries.size(), "the entry that was not acknowledged was trimmed: " + entries);
            assertEquals("{\"op\":0}", entries.get(0).getFields().get(RedisMqProducer.FIELD_BODY));
        }
    }

    @Test
    @DisplayName("an entry that no consumer group has read yet is not trimmed by age")
    void anUnreadEntryIsNotTrimmedByAge() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        // an entry of two hours ago, written by hand: the producer never writes an old entry
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.xadd(
                    prefix + TOPIC,
                    new StreamEntryID(System.currentTimeMillis() - 7_200_000L, 0),
                    Map.of(RedisMqProducer.FIELD_BODY, "old"));
        }

        // a consumer subscribes: its group has read nothing yet, the old entry is still to be read
        RedisOptions options = options(Map.of("maxlen-age-seconds", "3600"));
        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
        }

        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("new", "{\"op\":0}"));
            producer.flush();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
            assertEquals(2, entries.size(), "the entry that was not read yet was trimmed: " + entries);
            assertEquals("old", entries.get(0).getFields().get(RedisMqProducer.FIELD_BODY));
        }
    }

    @Test
    @DisplayName("an entry whose content is gone does not block the partition")
    void anEntryWithoutContentDoesNotBlockThePartition() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of());
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("gone", "{\"op\":0}"));
            producer.flush();
        }

        try (RedisMqConsumer consumer = new RedisMqConsumer(options, "test-group")) {
            consumer.subscribe(List.of(TOPIC));
            assertFalse(consumer.poll(Duration.ofMillis(2000)).isEmpty(), "the message was not delivered");

            // the entry is deleted from the stream: it is still pending, but its content is gone
            try (JedisPool pool = pool();
                    Jedis jedis = pool.getResource()) {
                List<StreamEntry> entries = jedis.xrange(prefix + TOPIC, "-", "+");
                jedis.xdel(prefix + TOPIC, entries.get(0).getID());
            }

            // the consumer reads the entry again: it must not fail on it, and it must
            // acknowledge it, or the partition is blocked for ever
            List<MqMessage> batch = consumer.poll(Duration.ofMillis(2000));
            assertEquals(1, batch.size(), "the entry that was not acknowledged was not delivered again");
            MqMessage delivered = batch.get(0);
            assertNotNull(
                    delivered.header(CdcHeaders.UNREADABLE),
                    "the loss of the content was not reported: " + delivered.getHeaders());

            consumer.commit();
            assertEquals(
                    0L,
                    consumer.pendingMessages().getOrDefault(TOPIC, 0L),
                    "the entry was not acknowledged: the partition is blocked");
        }
    }

    @Test
    @DisplayName("the messages of a consumer that died are taken over by another one")
    void theMessagesOfAConsumerThatDiedAreTakenOver() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of("claim-min-idle-ms", "50"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("42", "{\"op\":0,\"order_no\":\"A-1\"}"));
            producer.flush();
        }

        String group = "test-group-claim";
        // the first consumer takes the message and does not acknowledge it: it is the state of a
        // consumer that died
        try (RedisMqConsumer first = new RedisMqConsumer(options, group, "consumer-1")) {
            first.subscribe(List.of(TOPIC));
            assertEquals(1, first.poll(Duration.ofMillis(2000)).size(), "the message was not delivered");
        }

        // the entry waits for longer than the idle time of the claim
        sleep(150L);

        try (RedisMqConsumer second = new RedisMqConsumer(options, group, "consumer-2")) {
            second.subscribe(List.of(TOPIC));
            second.maintain();

            List<MqMessage> batch = second.poll(Duration.ofMillis(2000));
            assertEquals(1, batch.size(), "the message of the consumer that died was not taken over");
            assertEquals("42", batch.get(0).getKey(), "the message that was taken over is not the right one");
            second.commit();
        }

        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            assertEquals(
                    0L,
                    jedis.xpending(prefix + TOPIC, group).getTotal(),
                    "the message that was taken over was not acknowledged");
        }
    }

    @Test
    @DisplayName("a consumer does not take the messages it is processing away")
    void aConsumerDoesNotTakeItsOwnMessagesAway() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of("claim-min-idle-ms", "50"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("42", "{\"op\":0,\"order_no\":\"A-1\"}"));
            producer.flush();
        }

        String group = "test-group-own";
        try (RedisMqConsumer consumer = new RedisMqConsumer(options, group, "consumer-1")) {
            consumer.subscribe(List.of(TOPIC));
            assertEquals(1, consumer.poll(Duration.ofMillis(2000)).size(), "the message was not delivered");

            // the message is being processed: it waits for longer than the idle time of the claim
            sleep(150L);
            consumer.maintain();

            try (JedisPool pool = pool();
                    Jedis jedis = pool.getResource()) {
                List<StreamPendingEntry> pending =
                        jedis.xpending(prefix + TOPIC, group, XPendingParams.xPendingParams("-", "+", 10));
                assertEquals(1, pending.size(), "the entry that is being processed is not pending any more");
                assertEquals(
                        "consumer-1",
                        pending.get(0).getConsumerName(),
                        "the entry that is being processed was taken away");
                assertTrue(
                        pending.get(0).getIdleTime() >= 50L,
                        "the idle time of the entry was reset: the consumer took its own entry away");
            }
        }
    }

    @Test
    @DisplayName("a consumer that is gone is dropped from the group")
    void aConsumerThatIsGoneIsDroppedFromTheGroup() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        RedisOptions options = options(Map.of("claim-min-idle-ms", "50"));
        try (RedisMqProducer producer = new RedisMqProducer(options)) {
            producer.send(message("42", "{\"op\":0,\"order_no\":\"A-1\"}"));
            producer.flush();
        }

        String group = "test-group-dead";
        try (RedisMqConsumer first = new RedisMqConsumer(options, group, "consumer-1")) {
            first.subscribe(List.of(TOPIC));
            assertEquals(1, first.poll(Duration.ofMillis(2000)).size(), "the message was not delivered");
        }

        sleep(150L);

        try (RedisMqConsumer second = new RedisMqConsumer(options, group, "consumer-2")) {
            second.subscribe(List.of(TOPIC));
            second.maintain();

            try (JedisPool pool = pool();
                    Jedis jedis = pool.getResource()) {
                List<String> names = new ArrayList<>();
                for (StreamConsumerInfo consumer : jedis.xinfoConsumers(prefix + TOPIC, group)) {
                    names.add(consumer.getName());
                }
                assertFalse(names.contains("consumer-1"), "the consumer that is gone is still in the group: " + names);
                assertTrue(names.contains("consumer-2"), "the consumer that took over is not in the group: " + names);
            }
        }
    }

    /**
     * Waits a little.
     *
     * @param millis the time to wait (milliseconds)
     */
    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * @param key  the key of the message
     * @param body the body of the message
     * @return a message of the topic of the test
     */
    private static MqMessage message(String key, String body) {
        MqMessage message = new MqMessage();
        message.setTopic(TOPIC);
        message.setKey(key);
        message.setValue(body.getBytes(StandardCharsets.UTF_8));
        message.setHeaders(Map.of("cdc.db", "demo", "cdc.table", "t_order"));
        return message;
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

    /**
     * A handler that keeps the records of the log, so that a test can look at them.
     *
     * <p>The warning of the producer about the length of a stream is the only sign the operator
     * gets that the entries that were not consumed yet are about to be dropped, so it has to be
     * tested.
     */
    private static final class LogRecorder extends Handler {

        private final List<LogRecord> records = new ArrayList<>();

        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {
            // nothing to flush
        }

        @Override
        public void close() {
            // nothing to close
        }

        /**
         * @param needle the text the warning has to carry
         * @return whether a warning (or worse) mentions it
         */
        boolean warnsAbout(String needle) {
            for (LogRecord record : records) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()
                        && record.getMessage().contains(needle)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * @return the records that were kept
         */
        List<LogRecord> records() {
            return records;
        }
    }
}
