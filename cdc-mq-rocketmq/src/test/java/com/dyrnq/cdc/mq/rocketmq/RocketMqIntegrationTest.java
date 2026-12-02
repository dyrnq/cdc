package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * Tests of the RocketMQ implementation against a real broker.
 *
 * <p>They need a name server on {@code 127.0.0.1:9876}; when it is unavailable the tests are
 * skipped.
 */
class RocketMqIntegrationTest {

    private static final String NAMESRV = "127.0.0.1:9876";

    /**
     * The database of the topics of the test, it keeps them apart from the topics of a running
     * capture.
     */
    private static final String DB = "cdctest";

    /**
     * How long the tests wait for the broker.
     *
     * <p>The topic of a test is created by the first delivery to it, so the name server does not
     * know it yet when the consumer subscribes to it. The client refreshes the route of a topic
     * every 30 s and the rebalance follows on its own tick, so the first delivery can take up to
     * a minute. The deadline has to be above that, otherwise the test fails on a race that has
     * nothing to do with the code under test.
     */
    private static final long DEADLINE_MS = 90_000L;

    @BeforeAll
    static void skipWithoutTheBroker() {
        Assumptions.assumeTrue(reachable(), "the local RocketMQ is unavailable, skipping");
    }

    @Test
    @DisplayName("The messages keep their order and the headers survive the round trip")
    void roundTrip() throws Exception {
        // A topic of its own for every run: the broker keeps the messages of a topic, so a topic
        // that is shared between the runs would deliver the leftovers of the earlier ones to the
        // consumer (it starts at the oldest offset)
        String table = "t_order_" + System.currentTimeMillis();
        String topic = "flink." + DB + "." + table;
        String group = "cdc-test-" + System.currentTimeMillis();
        RocketMqOptions options = options();

        RocketMqProducer producer = new RocketMqProducer(options);
        try {
            for (int i = 0; i < 10; i++) {
                producer.send(message(topic, DB, table, i));
            }
            producer.flush();
        } finally {
            producer.close();
        }

        RocketMqConsumer consumer = new RocketMqConsumer(options, context(group));
        List<MqMessage> received = new ArrayList<>();
        try {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + DEADLINE_MS;
            while (received.size() < 10 && System.currentTimeMillis() < deadline) {
                List<MqMessage> batch = consumer.poll(Duration.ofMillis(500));
                if (!batch.isEmpty()) {
                    received.addAll(batch);
                    // The offset is only advanced once the messages have been landed
                    consumer.commit();
                }
            }
        } finally {
            consumer.close();
        }

        assertEquals(10, received.size(), "the messages did not arrive");
        for (int i = 0; i < received.size(); i++) {
            assertEquals(
                    "{\"op\":0,\"row\":{\"id\":" + i + "}}",
                    new String(received.get(i).getValue(), StandardCharsets.UTF_8),
                    "the order of the changes of a row must be preserved");
        }
        MqMessage first = received.get(0);
        assertEquals(topic, first.getTopic(), "the topic name has to be the CDC one");
        assertEquals("42|A001", first.getKey());
        assertEquals(DB, first.header("cdc.db"));
        assertEquals(table, first.header("cdc.table"));
        assertEquals("0", first.header("cdc.op"));
        // A header with an empty value is not carried by the broker, it is skipped by the producer
        assertNull(first.header("cdc.gtid"));
    }

    @Test
    @DisplayName("The topics that appear while the consumer runs are picked up")
    void refresh() throws Exception {
        String group = "cdc-test-" + System.currentTimeMillis();
        // A database of its own, so that the pattern matches no topic of the other tests and no
        // topic that an earlier run left on the broker
        String db = "cdcrefresh";
        // A topic of its own, so that it does not exist yet
        String table = "t_refresh_" + System.currentTimeMillis();
        String topic = "flink." + db + "." + table;
        RocketMqOptions options = options();

        RocketMqConsumer consumer = new RocketMqConsumer(options, context(group));
        try {
            consumer.subscribeByPattern("^flink\\." + db + "\\..*");
            assertFalse(consumer.subscribedTopics().contains(topic), "the topic does not exist yet");

            // The topic is created by the first delivery to it
            RocketMqProducer producer = new RocketMqProducer(options);
            try {
                producer.send(message(topic, db, table, 1));
            } finally {
                producer.close();
            }

            long deadline = System.currentTimeMillis() + DEADLINE_MS;
            while (!consumer.subscribedTopics().contains(topic) && System.currentTimeMillis() < deadline) {
                consumer.refresh();
                Thread.sleep(200L);
            }
            assertTrue(
                    consumer.subscribedTopics().contains(topic),
                    "the topic that appeared has to be subscribed: " + consumer.subscribedTopics());
        } finally {
            consumer.close();
        }
    }

    private static RocketMqOptions options() {
        return new RocketMqOptions(SpiOptions.of(Map.of("namesrv", NAMESRV, "ack-timeout-ms", "30000")));
    }

    private static MqContext context(String group) {
        return new MqContext(
                "rocketmq",
                Env.PROD,
                group,
                List.of(),
                "",
                SpiOptions.of(Map.of("namesrv", NAMESRV, "ack-timeout-ms", "30000")));
    }

    private static MqMessage message(String topic, String db, String table, int id) {
        MqMessage message = new MqMessage();
        message.setTopic(topic);
        message.setKey("42|A001");
        message.setValue(("{\"op\":0,\"row\":{\"id\":" + id + "}}").getBytes(StandardCharsets.UTF_8));
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("cdc.db", db);
        headers.put("cdc.table", table);
        headers.put("cdc.op", "0");
        headers.put("cdc.gtid", "");
        message.setHeaders(headers);
        return message;
    }

    private static boolean reachable() {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", 9876), 2000);
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
